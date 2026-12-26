"""
Function-calling agent over the cohort tools.

The model decides whether to build/modify a filter (via SessionManager) and
whether to run it for a count (via GuppyClient), looping until it produces a
final reply. Direct OpenAI SDK, no framework: the loop and tools live here, so it
mocks and traces like the rest of the pipeline.

Scope: six tools (build_query, count_cohort, explore_schema, answer_from_docs,
summarize_cohort, compare_cohort) + per-session memory of the last build + a
step cap + a trace.
No clarify-tool (the model asks in plain text), no export or streaming.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple, Union

from services.cohort_analyzer import (
    DEFAULT_SUMMARY_FIELDS,
    CohortAnalyzer,
    format_comparison,
    format_summary,
)
from services.guppy_client import DEFAULT_PCDC_GUPPY_ENDPOINT, MASKED_COUNT
from services.schema_explorer import SchemaExplorer, QUERY_TYPES
from services.session_manager import SessionManager


DEFAULT_AGENT_MODEL = "gpt-4o-mini"

# Counting is the point of the tool and the PCDC aggregation endpoint is public,
# so it is wired by default. Pass guppy_endpoint=None to build an agent that
# cannot run queries at all.
_DEFAULT_GUPPY_ENDPOINT = DEFAULT_PCDC_GUPPY_ENDPOINT

# Said to the user and to the model whenever Guppy withholds a count, so a
# suppressed cohort is never presented as empty, as an error, or as "-1".
_SUPPRESSED_COUNT_NOTE = (
    "The cohort has fewer than 5 subjects, so the exact count is withheld by the "
    "privacy rule. This is not zero and not an error."
)

# (messages, tools) -> the assistant message as a dict (role/content/tool_calls).
ChatFn = Callable[[List[dict], List[dict]], dict]


_SYSTEM_PROMPT = """\
You help researchers build and run cohort-discovery queries against a pediatric
cancer data commons.

- To turn a request into a filter, call build_query with the user's wording. It
  also handles follow-up edits like "change consortium to NODAL" or "also add
  males" — just pass the new wording.
- To get the number of matching subjects for the current filter, call
  count_cohort. Only call it after a successful build_query.
- To answer a question about the schema itself (which fields or nested tables
  exist, what values a field allows, or which field a value belongs to), call
  explore_schema instead of building a filter.
- To describe the make-up of the current cohort (its size and how it breaks down
  by sex, race, ethnicity, and consortium), call summarize_cohort. Only after a
  successful build_query. Those four are the only dimensions it covers: pass any
  the user named as "fields", and if the result reports one as unavailable, say
  so plainly rather than answering with a different breakdown.
- To compare the current cohort with another one, call compare_cohort with a
  short description of the other cohort (e.g. "NODAL" or "females"); it is read
  as an edit of the current cohort. Only after a successful build_query.
- To answer a question about PCDC itself, the portal, data access, the
  consortia, or what this assistant can and cannot do, call answer_from_docs.
  Use it for background questions, not for anything that needs the schema or a
  count.

After the tools run, answer briefly and plainly. If build_query reports errors or
that part of the request could not be expressed, say so rather than guessing. If
answer_from_docs finds nothing, say the documentation does not cover it instead
of answering from memory. If the request is ambiguous, ask one short clarifying
question instead of calling a tool. Never invent counts or field names.
"""

_CURRENT_COHORT_COUNT_RE = re.compile(
    r"\b(?:how many|count|number of|cohort size)\b.*\b(?:current|this|the)\s+cohort\b",
    re.IGNORECASE,
)

# Where one message stops describing a cohort and starts asking for something to
# be done with it ("...male subjects, then compare it with NODAL"). Values named
# after this point belong to the second request, not to the filter being built.
_FOLLOW_ON_CUE_RE = re.compile(
    r"\b(?:and\s+then|then|after\s+that|next|compare[sd]?|comparison|"
    r"summari[sz]e[sd]?|break\s+(?:it\s+)?down)\b",
    re.IGNORECASE,
)


_TOOLS: List[dict] = [
    {
        "type": "function",
        "function": {
            "name": "build_query",
            "description": (
                "Turn a natural-language cohort request into a validated filter. "
                "Use it for a new request or to modify the current one."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "description": "The user's cohort request or modification, in natural language.",
                    }
                },
                "required": ["query"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "count_cohort",
            "description": (
                "Run the most recently built query and return the number of "
                "matching subjects. Call after a successful build_query."
            ),
            "parameters": {"type": "object", "properties": {}},
        },
    },
    {
        "type": "function",
        "function": {
            "name": "explore_schema",
            "description": (
                "Look up the filterable PCDC schema. Use for questions about which "
                "fields or nested tables exist, what values a field allows, or which "
                "field a value belongs to — not to build a filter. For 'can I filter "
                "on X?' use describe with field=X: it answers whether X exists and "
                "names near misses, which listing tables does not."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "query_type": {
                        "type": "string",
                        "enum": list(QUERY_TYPES),
                        "description": (
                            "list_fields (fields of a table, or top-level if no path), "
                            "values (a field's allowed values), describe (a field's "
                            "type/values/description), find_value (which fields have a "
                            "value), list_tables (all nested tables)."
                        ),
                    },
                    "field": {"type": "string", "description": "Field name, for 'values' and 'describe'."},
                    "path": {"type": "string", "description": "Nested table name; for 'list_fields' or to disambiguate a field."},
                    "value": {"type": "string", "description": "An enum value, for 'find_value'."},
                },
                "required": ["query_type"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "answer_from_docs",
            "description": (
                "Answer from the curated PCDC documentation: what PCDC and the "
                "data portal are, the consortia, data access and Guppy, and this "
                "assistant's own capabilities and limits. Not for schema lookups "
                "and not for counts."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "question": {
                        "type": "string",
                        "description": "The user's question, in their own words.",
                    }
                },
                "required": ["question"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "summarize_cohort",
            "description": (
                "Summarize the current cohort: total subjects and the breakdown by "
                "sex, race, ethnicity, and consortium. Call after a successful "
                "build_query. If the user named the dimensions they want, pass them "
                "as 'fields' — anything outside those four comes back reported as "
                "unavailable, which is the honest answer to give."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "fields": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": (
                            "Dimensions the user asked to break the cohort down by. "
                            "Omit for the standard summary."
                        ),
                    }
                },
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "compare_cohort",
            "description": (
                "Compare the current cohort with another one, side by side. Pass a short "
                "natural-language description of the other cohort (e.g. 'NODAL' or "
                "'females'); it is read as an edit of the current cohort. Call after a "
                "successful build_query."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "comparison_query": {
                        "type": "string",
                        "description": "The other cohort to compare against, in natural language.",
                    }
                },
                "required": ["comparison_query"],
            },
        },
    },
]


@dataclass
class AgentStep:
    tool: str
    arguments: dict
    result: dict


@dataclass
class AgentResult:
    reply: str
    session_id: str
    steps: List[AgentStep] = field(default_factory=list)
    llm_calls: int = 0
    stopped: bool = False        # True if the step cap was hit before a reply


class CohortAgent:
    def __init__(
        self,
        session_manager: SessionManager,
        *,
        guppy_client=None,
        schema_explorer=None,
        cohort_analyzer=None,
        knowledge_qa=None,
        chat_fn: Optional[ChatFn] = None,
        client=None,
        model: str = DEFAULT_AGENT_MODEL,
        max_steps: int = 6,
        temperature: float = 0.0,
    ):
        if max_steps < 1:
            raise ValueError(f"max_steps must be >= 1, got {max_steps}")
        self.session_manager = session_manager
        self.model = model
        self.max_steps = max_steps
        self.temperature = temperature

        self._guppy = guppy_client
        self._explorer = schema_explorer
        self._analyzer = cohort_analyzer
        self._knowledge = knowledge_qa
        self._chat_fn = chat_fn
        self._client = client
        self._last_build: Dict[str, Any] = {}   # session_id -> last good BuildResult

    @classmethod
    def from_files(
        cls,
        pcdc_path: Union[str, Path],
        gitops_path: Union[str, Path],
        *,
        guppy_endpoint: Optional[str] = _DEFAULT_GUPPY_ENDPOINT,
        token_provider=None,
        session_store=None,
        model: str = DEFAULT_AGENT_MODEL,
        schema_preview_limit: int = 40,
        knowledge_dir: Optional[Union[str, Path]] = None,
        **builder_kwargs,
    ) -> "CohortAgent":
        sm = SessionManager.from_files(pcdc_path, gitops_path, store=session_store, **builder_kwargs)
        # Reuse the schema the pipeline already loaded; do not read it twice.
        explorer = SchemaExplorer(sm.qb.schema, preview_limit=schema_preview_limit)

        guppy = None
        analyzer = None
        if guppy_endpoint:
            from services.guppy_client import GuppyClient
            guppy = GuppyClient(guppy_endpoint, token_provider=token_provider)
            # Restrict the analyzer to fields this commons actually exposes at the
            # top level, so a default summary field it lacks is dropped, not errored.
            known = [s.name for s in sm.qb.schema.top_level_fields()]
            analyzer = CohortAnalyzer(guppy, known_fields=known)

        # The curated docs ship with the backend, so they load by default.
        from services.knowledge_qa import KnowledgeQA, default_knowledge_dir

        docs = Path(knowledge_dir or default_knowledge_dir())
        knowledge = KnowledgeQA.from_dir(docs) if docs.exists() else None

        return cls(
            sm,
            guppy_client=guppy,
            schema_explorer=explorer,
            cohort_analyzer=analyzer,
            knowledge_qa=knowledge,
            model=model,
        )

    def chat(self, session_id: str, message: str) -> AgentResult:
        # A clear request to count an already built cohort does not need model
        # routing. Keeping it local makes follow-up count requests reliable.
        if (
            session_id in self._last_build
            and _CURRENT_COHORT_COUNT_RE.search(message)
        ):
            result = self._count(session_id)
            step = AgentStep(tool="count_cohort", arguments={}, result=result)
            if "total_count" in result:
                return AgentResult(
                    reply=result.get("count_note")
                    or f"The current cohort contains {result['total_count']:,} subjects.",
                    session_id=session_id,
                    steps=[step],
                )
            return AgentResult(
                reply=f"I couldn't count the current cohort: {result['error']}",
                session_id=session_id,
                steps=[step],
            )

        messages: List[dict] = [
            {"role": "system", "content": self._system_prompt_for(session_id)},
            {"role": "user", "content": message},
        ]
        steps: List[AgentStep] = []
        calls = 0

        for _ in range(self.max_steps):
            assistant = self._complete(messages, _TOOLS)
            calls += 1
            messages.append(assistant)

            tool_calls = assistant.get("tool_calls") or []
            if not tool_calls:
                return AgentResult(
                    reply=assistant.get("content") or "",
                    session_id=session_id,
                    steps=steps,
                    llm_calls=calls,
                )

            for call in tool_calls:
                fn = call.get("function", {})
                name = fn.get("name", "")
                try:
                    args = json.loads(fn.get("arguments") or "{}")
                except json.JSONDecodeError:
                    args = {}

                result = self._dispatch(
                    session_id, name, args, original_message=message,
                )
                steps.append(AgentStep(tool=name, arguments=args, result=result))
                messages.append({
                    "role": "tool",
                    "tool_call_id": call.get("id"),
                    "content": json.dumps(result, ensure_ascii=False),
                })

        return AgentResult(
            reply="I wasn't able to finish that in a reasonable number of steps.",
            session_id=session_id,
            steps=steps,
            llm_calls=calls,
            stopped=True,
        )

    def _system_prompt_for(self, session_id: str) -> str:
        """The system prompt, plus the cohort this session already has.

        Each turn starts a fresh message list, so nothing carries over on its own.
        The cohort lives server-side in _last_build, but only the model chooses
        which tool to call, and every analysis tool is documented as "after a
        successful build_query" -- so without being told the cohort exists it
        asks the user to describe one instead of calling the tool.
        """
        build = self._last_build.get(session_id)
        if build is None or not getattr(build, "ok", False) or build.wire is None:
            return _SYSTEM_PROMPT
        return (
            f"{_SYSTEM_PROMPT}\n"
            "This session already built a cohort, so count_cohort can be called "
            "on it right away without building it again. Its filter is:\n"
            f"{json.dumps(build.wire, ensure_ascii=False)}\n"
            "Read a follow-up as an edit of this cohort unless the user clearly "
            "starts a new one.\n"
        )

    def reset(self, session_id: str) -> None:
        self.session_manager.reset(session_id)
        self._last_build.pop(session_id, None)

    # --- tool dispatch 

    def _dispatch(
        self,
        session_id: str,
        name: str,
        args: dict,
        *,
        original_message: Optional[str] = None,
    ) -> dict:
        try:
            if name == "build_query":
                # The model can emit {"query": null} or a non-string; neither
                # may leak through as the literal string "None".
                query = args.get("query")
                if not isinstance(query, str):
                    query = original_message
                if not isinstance(query, str):
                    return {"error": "empty query"}
                query, omitted = self._reconcile_query(query, original_message)
                result = self._build(session_id, query)
                if omitted and result.get("ok"):
                    result.setdefault("warnings", []).append(
                        f"{', '.join(omitted)} was mentioned in the request but is "
                        "not part of this cohort filter"
                    )
                return result
            if name == "count_cohort":
                return self._count(session_id)
            if name == "explore_schema":
                return self._explore(args)
            if name == "summarize_cohort":
                fields = args.get("fields")
                if not isinstance(fields, list) or not fields:
                    fields = None
                return self._summarize(session_id, fields)
            if name == "compare_cohort":
                comparison_query = args.get("comparison_query")
                if not isinstance(comparison_query, str):
                    return {"error": "empty comparison query"}
                return self._compare(session_id, comparison_query)
            if name == "answer_from_docs":
                return self._answer_from_docs(args)
            return {"error": f"unknown tool {name!r}"}
        except Exception as e:  # noqa: BLE001
            # Tool errors come back as a result, not an exception, so the loop survives.
            return {"error": f"tool {name!r} failed: {type(e).__name__}: {e}"}

    def _recognized_values(self, text: Optional[str]) -> Optional[set]:
        """Schema values the normalizer finds in `text`, or None if it cannot say.

        Deterministic and local -- no model call, no network -- so this is cheap
        enough to run on every build.
        """
        builder = getattr(self.session_manager, "qb", None)
        generator = getattr(builder, "generator", None)
        normalizer = getattr(generator, "normalizer", None)
        if normalizer is None or not text:
            return None
        try:
            return {term.value for term in normalizer.normalize(text).terms}
        except Exception:  # noqa: BLE001
            # Recognition is a safeguard, not the job; never fail a build over it.
            return None

    def _reconcile_query(
        self,
        query: str,
        original_message: Optional[str],
    ) -> Tuple[str, Tuple[str, ...]]:
        """Decide what build_query should actually receive.

        The model rewrites the message before passing it on, and the rewrite can
        lose a value the user named -- "INSTRuCT subjects who were under 5 years
        old at tumor assessment" arrived as "subjects who were under 5 years old
        at tumor assessment", giving a cohort of everyone with no warning.

        Not every omission is a mistake: "build a cohort of INRG males, then
        compare it with NODAL" is two requests, and NODAL belongs to the second.
        So a lost value only counts when it was named before the message turns to
        what should be done with the cohort. Returns the wording to build from
        and the values deliberately left out, for the caller to surface.
        """
        if not original_message:
            return query, ()

        # An edit is recognised from the user's own phrasing ("restrict ...");
        # a paraphrase can strip that cue, so the original always wins here.
        is_modification = getattr(self.session_manager, "looks_like_modification", None)
        if callable(is_modification) and is_modification(original_message):
            return original_message, ()

        original_values = self._recognized_values(original_message)
        if original_values is None:
            return query, ()
        lost = original_values - (self._recognized_values(query) or set())
        if not lost:
            return query, ()

        cue = _FOLLOW_ON_CUE_RE.search(original_message)
        cue_at = cue.start() if cue else len(original_message)
        lowered = original_message.lower()
        # A value the normalizer canonicalised ("mets" -> "Metastatic") will not
        # be found literally; treating that as part of the cohort keeps the
        # safer branch, which is to rebuild from the user's own words.
        for_this_cohort = {v for v in lost if lowered.find(v.lower()) < cue_at}
        if not for_this_cohort:
            return query, tuple(sorted(lost))

        # Rebuild from the user's wording, stopping where the follow-on request
        # begins so its values are not pulled into the filter.
        restored = original_message[:cue_at].strip() or original_message
        return restored, tuple(sorted(lost - for_this_cohort))

    def _build(self, session_id: str, query: str) -> dict:
        if not query.strip():
            return {"error": "empty query"}
        turn = self.session_manager.turn(session_id, query)
        build = turn.build
        # Keep only a successful build; a failed one must not wipe the last good query.
        if build.ok:
            self._last_build[session_id] = build
        result = {
            "mode": turn.mode,
            "ok": build.ok,
            "filter": build.wire,
            "errors": list(build.errors),
            "warnings": list(build.warnings),
        }
        # A modification changes the cohort, so report the size of its result
        # even when the model does not make a separate count request.
        if build.ok and turn.mode == "modify":
            counted = self._count(session_id)
            if "error" in counted:
                result["count_error"] = counted["error"]
            else:
                result.update(counted)
        return result

    def _count(self, session_id: str) -> dict:
        build = self._last_build.get(session_id)
        if build is None or not build.ok or build.graphql is None:
            return {"error": "no valid query has been built yet; call build_query first"}
        if self._guppy is None:
            return {"error": "execution is not available (no Guppy client configured)"}
        res = self._guppy.execute(build.graphql, data_type=build.data_type)
        if not res.ok:
            return {"error": "; ".join(res.errors) or "execution failed"}
        if getattr(res, "total_masked", False):
            # The client parses the sentinel away; restore it, since API clients
            # recognise a withheld count by -1.
            return {"total_count": MASKED_COUNT, "count_note": _SUPPRESSED_COUNT_NOTE}
        # Count only: histograms stay out of the tool result (and the prompt),
        # matching the module scope and the count_cohort tool description.
        return {"total_count": res.total_count}

    def _explore(self, args: dict) -> dict:
        if self._explorer is None:
            return {"error": "schema exploration is not available"}
        query_type = args.get("query_type")
        if not isinstance(query_type, str) or not query_type.strip():
            return {"error": "missing query_type"}
        result = self._explorer.answer(
            query_type,
            field=args.get("field"),
            path=args.get("path"),
            value=args.get("value"),
        )
        # Return the human-readable text only; the model relays it. The full
        # structured data stays out of the prompt to keep context lean.
        return {"kind": result.kind, "text": result.text}

    def _summarize(self, session_id: str, fields: Optional[List[str]] = None) -> dict:
        build = self._last_build.get(session_id)
        if build is None or not build.ok or build.wire is None:
            return {"error": "no cohort built yet; call build_query first"}
        if self._analyzer is None:
            return {"error": "cohort analysis is not available (no Guppy client configured)"}

        # Passing the dimensions the user asked for lets the analyzer's own
        # allowlist answer "not available" for a nested field like tumor_site,
        # instead of the model quietly summarising something else.
        summary = self._analyzer.summarize(
            build.wire, label="current cohort", fields=fields
        )
        if summary.errors:
            return {"error": "; ".join(summary.errors)}
        out: Dict[str, Any] = {"text": format_summary(summary)}
        if summary.warnings:
            out["warnings"] = list(summary.warnings)
            # A dropped field is usually a real schema field the analyzer cannot
            # break down by (tumor_site lives on a nested table), not a typo.
            # Naming what it does cover keeps the model from calling it invalid.
            out["supported_fields"] = list(DEFAULT_SUMMARY_FIELDS)
        return out

    def _compare(self, session_id: str, comparison_query: str) -> dict:
        if not comparison_query.strip():
            return {"error": "empty comparison query"}
        build = self._last_build.get(session_id)
        if build is None or not build.ok or build.wire is None:
            return {"error": "no cohort built yet; call build_query first"}
        if self._analyzer is None:
            return {"error": "cohort analysis is not available (no Guppy client configured)"}

        # Build cohort B as an edit of the current cohort A, without touching
        # session state: this filter is a throwaway used only for the comparison,
        # so it is never stored in _last_build or the session store.
        b = self.session_manager.qb.build(comparison_query, current_filter=build.wire)
        if not b.ok or b.wire is None:
            return {"error": "; ".join(b.errors) or "could not build the comparison cohort"}

        comparison = self._analyzer.compare(
            build.wire, b.wire, label_a="current", label_b=comparison_query.strip(),
        )
        if comparison.errors:
            return {"error": "; ".join(comparison.errors)}

        out: Dict[str, Any] = {"text": format_comparison(comparison)}
        # Surface warnings from building B (e.g. dropped ranges) next to the
        # analyzer's own, so the model can caveat the comparison cohort.
        warnings = list(comparison.warnings) + [f"comparison cohort: {w}" for w in b.warnings]
        if warnings:
            out["warnings"] = warnings
        return out
    def _answer_from_docs(self, args: dict) -> dict:
        if self._knowledge is None:
            return {"error": "curated documentation is not available"}
        question = args.get("question")
        if not isinstance(question, str) or not question.strip():
            return {"error": "missing question"}
        result = self._knowledge.answer(question)
        # kind is "answer" or "no_match"; the model is told to relay a no_match
        # rather than fill the gap from memory.
        return {"kind": result.kind, "text": result.text, "sources": list(result.sources)}

    # --- model call -----------------------------------------------------------

    def _complete(self, messages: List[dict], tools: List[dict]) -> dict:
        if self._chat_fn is not None:
            return self._chat_fn(messages, tools)

        client = self._get_client()
        resp = client.chat.completions.create(
            model=self.model,
            messages=messages,
            tools=tools,
            temperature=self.temperature,
            parallel_tool_calls=False,
        )
        return resp.choices[0].message.model_dump(exclude_none=True)

    def _get_client(self):
        if self._client is None:
            from services.openai_client import build_openai_client
            self._client = build_openai_client()
        return self._client
