from collections.abc import Callable
from dataclasses import dataclass
from inspect import Parameter, Signature, signature
from typing import get_type_hints

from ._native import DependencyKey, default_parse_dependency


@dataclass(frozen=True, slots=True)
class Invocation:
    handler: Callable[..., object]
    signature: Signature
    wire: Signature
    dependencies: tuple[tuple[str, DependencyKey], ...]


def resolved_signature(handler: Callable[..., object]) -> Signature:
    original = signature(handler)
    hints = get_type_hints(handler, include_extras=True)
    parameters: list[Parameter] = []
    for parameter in original.parameters.values():
        annotation = hints.get(parameter.name, parameter.annotation)
        resolved = parameter.replace(annotation=annotation)
        parameters.append(resolved)
    return_type = hints.get("return", original.return_annotation)
    return original.replace(parameters=parameters, return_annotation=return_type)


def describe(handler: Callable[..., object]) -> Invocation | None:
    prepared = getattr(handler, "__papilio_dishka_invocation__", None)
    if isinstance(prepared, Invocation):
        return prepared

    original = resolved_signature(handler)
    dependencies: list[tuple[str, DependencyKey]] = []
    wire: list[Parameter] = []
    for parameter in original.parameters.values():
        dependency = default_parse_dependency(parameter, parameter.annotation)
        if dependency is None:
            wire.append(parameter)
            continue
        if parameter.kind in (Parameter.VAR_POSITIONAL, Parameter.VAR_KEYWORD):
            raise TypeError(
                "Dishka requires a named parameter for each task dependency."
            )
        dependencies.append((parameter.name, dependency))

    if not dependencies:
        return None

    arguments = original.replace(parameters=wire)
    dependencies_tuple = tuple(dependencies)
    return Invocation(handler, original, arguments, dependencies_tuple)


def annotations(signature: Signature) -> dict[str, object]:
    parameters = {
        parameter.name: parameter.annotation
        for parameter in signature.parameters.values()
        if parameter.annotation is not Signature.empty
    }
    if signature.return_annotation is not Signature.empty:
        parameters["return"] = signature.return_annotation
    return parameters
