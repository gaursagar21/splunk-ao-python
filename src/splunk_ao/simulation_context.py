"""Local and propagated context for SDK simulation telemetry."""

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from os import getenv
from uuid import UUID

from opentelemetry import baggage
from opentelemetry.context import Context

_PROJECT_ID = "splunk_ao.simulation.project_id"
_AGENT_STREAM_ID = "splunk_ao.simulation.agent_stream_id"
_RUN_ID = "splunk_ao.simulation.run_id"
_SCENARIO_ID = "splunk_ao.simulation.scenario_id"
_SIMULATION_BAGGAGE_KEYS = (_PROJECT_ID, _AGENT_STREAM_ID, _RUN_ID, _SCENARIO_ID)


@dataclass(frozen=True)
class SimulationSpanContext:
    """The IDs needed to route and tag a simulation span."""

    project_id: UUID
    agent_stream_id: UUID
    run_id: UUID
    scenario_id: UUID

    def span_attributes(self) -> tuple[tuple[str, str], ...]:
        return ((_RUN_ID, str(self.run_id)), (_SCENARIO_ID, str(self.scenario_id)))


_simulation_context: ContextVar[SimulationSpanContext | None] = ContextVar("simulation_span_context", default=None)


@contextmanager
def simulation_span_context(simulation: SimulationSpanContext) -> Iterator[None]:
    token = _simulation_context.set(simulation)
    try:
        yield
    finally:
        _simulation_context.reset(token)


def get_inbound_simulation_span_context(context: Context | None = None) -> SimulationSpanContext | None:
    """Read a complete set of simulation IDs when the service trusts incoming baggage."""
    if getenv("SPLUNK_AO_TRUST_SIMULATION_BAGGAGE", "").lower() != "true":
        return None

    ids: list[UUID] = []
    for key in _SIMULATION_BAGGAGE_KEYS:
        value = baggage.get_baggage(key, context=context)
        if not isinstance(value, str):
            return None
        try:
            ids.append(UUID(value))
        except ValueError:
            return None

    project_id, agent_stream_id, run_id, scenario_id = ids
    if project_id.version != 4 or agent_stream_id.version != 4:
        return None
    return SimulationSpanContext(project_id, agent_stream_id, run_id, scenario_id)


def get_simulation_span_context(context: Context | None = None) -> SimulationSpanContext | None:
    """Use the local simulation when active, otherwise use incoming baggage."""
    return _simulation_context.get() or get_inbound_simulation_span_context(context)


def context_with_simulation_baggage(context: Context, simulation: SimulationSpanContext | None) -> Context:
    """Replace only the SDK's simulation baggage keys."""
    existing = baggage.get_all(context=context)
    for key in _SIMULATION_BAGGAGE_KEYS:
        if key in existing:
            context = baggage.remove_baggage(key, context=context)

    if simulation is None:
        return context

    context = baggage.set_baggage(_PROJECT_ID, str(simulation.project_id), context=context)
    context = baggage.set_baggage(_AGENT_STREAM_ID, str(simulation.agent_stream_id), context=context)
    for key, value in simulation.span_attributes():
        context = baggage.set_baggage(key, value, context=context)
    return context


def simulation_attributes(context: Context | None = None) -> tuple[tuple[str, str], ...]:
    simulation = get_simulation_span_context(context)
    return simulation.span_attributes() if simulation is not None else ()
