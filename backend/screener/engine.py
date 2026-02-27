"""
backend/screener/engine.py
==========================
Core evaluation engine for the Indian intraday stock screener.

Architecture
------------
* ``ScreenerEngine`` loads a list of rule callables from
  ``screener.rules.my_rules.ACTIVE_RULES`` at construction time.
* ``evaluate()`` runs every active rule against a ``SymbolData`` instance and
  returns ``True`` only when **all** rules pass (logical AND).  A per-rule
  exception is caught, logged, and treated as ``False`` so that a single bad
  rule can never crash the screener loop.
* ``get_rule_results()`` returns a per-rule pass/fail dict for debugging and
  the developer UI.
* ``reload_rules()`` hot-reloads ``screener.rules.my_rules`` at runtime so
  that rule changes take effect without a server restart.

The module also exposes:
* ``engine``          — process-wide singleton ``ScreenerEngine`` instance.
* ``evaluate_rules``  — convenience function that delegates to the singleton.
"""

from __future__ import annotations

import importlib
import logging
from typing import TYPE_CHECKING, Callable

if TYPE_CHECKING:
    from data.store import SymbolData

logger = logging.getLogger(__name__)

# Type alias for a screener rule callable
RuleFn = Callable[["SymbolData"], bool]


# ---------------------------------------------------------------------------
# ScreenerEngine
# ---------------------------------------------------------------------------

class ScreenerEngine:
    """Evaluates a configurable set of rules against a ``SymbolData`` object.

    Rules are loaded from ``screener.rules.my_rules.ACTIVE_RULES`` on
    construction and can be refreshed at runtime via ``reload_rules()``.
    """

    def __init__(self) -> None:
        self._rules: list[RuleFn] = []
        self._load_rules()

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _load_rules(self) -> None:
        """Import (or re-import) ``my_rules`` and cache ACTIVE_RULES."""
        try:
            from screener.rules import my_rules  # type: ignore[import]
            rules: list[RuleFn] = list(my_rules.ACTIVE_RULES)
            self._rules = rules
            names = [r.__name__ for r in rules]
            logger.info("ScreenerEngine: loaded %d rule(s): %s", len(names), names)
        except Exception:
            logger.exception(
                "ScreenerEngine: failed to load rules from screener.rules.my_rules; "
                "engine will match nothing until reload_rules() succeeds."
            )
            self._rules = []

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def evaluate(self, data: "SymbolData") -> bool:
        """Run all active rules against *data*.

        Returns
        -------
        bool
            ``True`` if every active rule returns ``True``; ``False`` if any
            rule returns ``False`` or raises an exception.  When there are no
            active rules, returns ``False`` (a screener with no rules matches
            nothing by convention — avoids accidental "all symbols match").
        """
        if not self._rules:
            return False

        for rule in self._rules:
            try:
                result = rule(data)
            except Exception:
                logger.warning(
                    "ScreenerEngine.evaluate: rule %r raised an exception for "
                    "symbol %r — treating as False.",
                    getattr(rule, "__name__", repr(rule)),
                    getattr(data, "symbol", "?"),
                    exc_info=True,
                )
                return False

            if not result:
                return False

        return True

    def get_rule_results(self, data: "SymbolData") -> dict[str, bool]:
        """Return a per-rule pass/fail mapping for *data*.

        Unlike ``evaluate()``, this method does **not** short-circuit — every
        rule is evaluated regardless of earlier results so that the caller can
        see exactly which rules are failing.

        Parameters
        ----------
        data:
            The ``SymbolData`` snapshot to evaluate.

        Returns
        -------
        dict[str, bool]
            Keys are rule function names; values are ``True`` (pass) or
            ``False`` (fail or exception).
        """
        results: dict[str, bool] = {}
        for rule in self._rules:
            name = getattr(rule, "__name__", repr(rule))
            try:
                results[name] = bool(rule(data))
            except Exception:
                logger.warning(
                    "ScreenerEngine.get_rule_results: rule %r raised an exception "
                    "for symbol %r.",
                    name,
                    getattr(data, "symbol", "?"),
                    exc_info=True,
                )
                results[name] = False
        return results

    def reload_rules(self) -> None:
        """Hot-reload rules from ``screener/rules/my_rules.py``.

        Calls ``importlib.reload`` on the module so that any edits made to
        ``my_rules.py`` after the server started are picked up without a
        restart.  Thread-safety note: the update to ``self._rules`` is a
        single attribute assignment (atomic in CPython) so callers are
        unlikely to observe a torn state, but do not rely on this in
        multi-process deployments.
        """
        try:
            from screener.rules import my_rules as _my_rules  # type: ignore[import]
            importlib.reload(_my_rules)
            self._rules = list(_my_rules.ACTIVE_RULES)
            names = [r.__name__ for r in self._rules]
            logger.info(
                "ScreenerEngine.reload_rules: reloaded %d rule(s): %s",
                len(names),
                names,
            )
        except Exception:
            logger.exception(
                "ScreenerEngine.reload_rules: reload failed — keeping previous rules."
            )

    # ------------------------------------------------------------------
    # Dunder helpers
    # ------------------------------------------------------------------

    def __repr__(self) -> str:
        names = [getattr(r, "__name__", repr(r)) for r in self._rules]
        return f"ScreenerEngine(rules={names!r})"


# ---------------------------------------------------------------------------
# Module-level singleton and convenience function
# ---------------------------------------------------------------------------

#: Process-wide singleton.  Import and use this directly rather than
#: constructing a new ``ScreenerEngine`` per request.
engine = ScreenerEngine()


def evaluate_rules(data: "SymbolData") -> bool:
    """Convenience wrapper — delegates to the module-level ``engine`` singleton.

    Parameters
    ----------
    data:
        A ``SymbolData`` object representing a single instrument's current
        market state.

    Returns
    -------
    bool
        ``True`` if all active rules pass for *data*, ``False`` otherwise.
    """
    return engine.evaluate(data)
