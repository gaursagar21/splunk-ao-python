"""Immutable OTLP span preparation before serialization."""

from __future__ import annotations

from collections.abc import Sequence

from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.sdk.trace.export import SpanExporter, SpanExportResult
from opentelemetry.util.types import Attributes

from splunk_ao.exporter.diagnostics import ExportHealth, get_export_health
from splunk_ao.simulation_context import SimulationSpanContext

ROUTING_ATTRIBUTE_KEYS = frozenset(
    {
        "splunk_ao.project.name",
        "splunk_ao.project.id",
        "splunk_ao.agentstream.name",
        "splunk_ao.agentstream.id",
        "splunk_ao.logstream.name",
        "splunk_ao.logstream.id",
        "splunk_ao.experiment.id",
        "galileo.project.name",
        "galileo.project.id",
        "galileo.logstream.name",
        "galileo.logstream.id",
        "galileo.experiment.id",
    }
)
# Direct AO ingest accepts at most this many destinations per OTLP request.
_MAX_DESTINATIONS_PER_REQUEST = 16


class _SimulationRoutedSpan(ReadableSpan):
    """A completed span whose SDK-captured simulation route is already stamped."""


def _copy_span(
    span: ReadableSpan, resource: Resource, attributes: Attributes, span_type: type[ReadableSpan] = ReadableSpan
) -> ReadableSpan:
    return span_type(
        name=span.name,
        context=span.context,
        parent=span.parent,
        resource=resource,
        attributes=attributes,
        events=span.events,
        links=span.links,
        kind=span.kind,
        status=span.status,
        start_time=span.start_time,
        end_time=span.end_time,
        instrumentation_scope=span.instrumentation_scope,
    )


def copy_span_for_export(span: ReadableSpan, routing_resource: Resource | None = None) -> ReadableSpan:
    """Return an immutable span copy with final attributes and routing."""
    if isinstance(span, _SimulationRoutedSpan):
        if routing_resource is None:
            return span
        # Preserve detected defaults without reintroducing the configured destination.
        resource_attributes = {
            key: value for key, value in routing_resource.attributes.items() if key not in ROUTING_ATTRIBUTE_KEYS
        }
        resource_attributes.update(span.resource.attributes)
        schema_url = span.resource.schema_url or routing_resource.schema_url
        if resource_attributes == span.resource.attributes and schema_url == span.resource.schema_url:
            return span
        return _copy_span(span, Resource(resource_attributes, schema_url), span.attributes, _SimulationRoutedSpan)
    attributes = {key: value for key, value in (span.attributes or {}).items() if key not in ROUTING_ATTRIBUTE_KEYS}
    source_resource = span.resource or Resource({})
    base_resource = Resource(
        {key: value for key, value in source_resource.attributes.items() if key not in ROUTING_ATTRIBUTE_KEYS},
        schema_url=source_resource.schema_url,
    )
    resource = routing_resource.merge(base_resource) if routing_resource is not None else base_resource
    return _copy_span(span, resource, attributes)


def route_simulation_span(span: ReadableSpan, simulation: SimulationSpanContext | None) -> ReadableSpan:
    """Copy a completed span with the simulation route captured when it started."""
    if simulation is None:
        return span
    attributes = {key: value for key, value in (span.attributes or {}).items() if key not in ROUTING_ATTRIBUTE_KEYS}
    attributes.update(simulation.span_attributes())
    source_resource = span.resource or Resource({})
    resource_attributes = {
        key: value for key, value in source_resource.attributes.items() if key not in ROUTING_ATTRIBUTE_KEYS
    }
    resource_attributes["splunk_ao.project.id"] = str(simulation.project_id)
    resource_attributes["splunk_ao.logstream.id"] = str(simulation.agent_stream_id)
    resource = Resource(resource_attributes, schema_url=source_resource.schema_url)
    return _copy_span(span, resource, attributes, _SimulationRoutedSpan)


class NormalizingSpanExporter(SpanExporter):
    """Apply SDK routing to completed spans before delegating export."""

    def __init__(self, delegate: SpanExporter, routing_resource: Resource | None = None) -> None:
        self._delegate = delegate
        self._routing_resource = routing_resource

    @property
    def delegate(self) -> SpanExporter:
        """Return the wrapped exporter for SDK composition and diagnostics."""
        return self._delegate

    @property
    def export_health(self) -> ExportHealth:
        """Return the delegate's receiver-acknowledgement health snapshot."""
        return get_export_health(self._delegate)

    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        """Export immutable copies of the supplied spans."""
        if not any(isinstance(span, _SimulationRoutedSpan) for span in spans):
            return self._delegate.export(tuple(copy_span_for_export(span, self._routing_resource) for span in spans))

        result = SpanExportResult.SUCCESS
        batch: list[ReadableSpan] = []
        destinations: set[tuple[tuple[str, str], ...]] = set()
        for span in spans:
            normalized = copy_span_for_export(span, self._routing_resource)
            destination = tuple(
                sorted(
                    (key, str(value))
                    for key, value in normalized.resource.attributes.items()
                    if key in ROUTING_ATTRIBUTE_KEYS
                )
            )
            if destination not in destinations and len(destinations) == _MAX_DESTINATIONS_PER_REQUEST:
                if self._delegate.export(tuple(batch)) != SpanExportResult.SUCCESS:
                    result = SpanExportResult.FAILURE
                batch.clear()
                destinations.clear()
            batch.append(normalized)
            destinations.add(destination)
        last_result = self._delegate.export(tuple(batch))
        return last_result if result == SpanExportResult.SUCCESS else result

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        """Delegate flushing exactly once."""
        return self._delegate.force_flush(timeout_millis)

    def shutdown(self) -> None:
        """Delegate shutdown exactly once."""
        self._delegate.shutdown()
