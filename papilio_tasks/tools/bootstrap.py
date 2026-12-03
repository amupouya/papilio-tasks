"""Discover definitions in application-selected Python packages."""

import importlib
import inspect
import pkgutil
from collections.abc import Iterator, Sequence
from importlib.machinery import PathFinder
from types import ModuleType


class Bootstrapper:
    def __init__(self, modules: Sequence[str] = ()) -> None:
        self.roots = tuple(modules)

    def modules(self, name: str) -> list[ModuleType]:
        """Find name.py or name/ below the roots; propagate import errors."""
        visited: set[str] = set()

        def walk(
            path: str, locations: Sequence[str], selected: bool = False
        ) -> Iterator[ModuleType]:
            if path in visited:
                return
            visited.add(path)
            selected = selected or path == name or path.endswith("." + name)
            if selected:
                yield importlib.import_module(path)
            for info in sorted(
                pkgutil.iter_modules(locations, prefix=path + ".")
            ):
                if info.ispkg:
                    spec = PathFinder.find_spec(info.name, locations)
                    if spec and spec.submodule_search_locations is not None:
                        yield from walk(
                            info.name,
                            spec.submodule_search_locations,
                            selected,
                        )
                elif selected or info.name.endswith("." + name):
                    yield from walk(info.name, (), selected)

        found = {}
        for root in sorted(set(self.roots)):
            package = importlib.import_module(root)
            locations = getattr(package, "__path__", ())
            for module in walk(root, locations):
                found[module.__name__] = module
        return [found[key] for key in sorted(found)]

    def classes[T](self, name: str, base: type[T]) -> list[type[T]]:
        """Return local concrete subclasses once, including package files."""
        found: list[type[T]] = []
        seen: set[type[T]] = set()
        for module in self.modules(name):
            for _, obj in inspect.getmembers(module, inspect.isclass):
                if (
                    obj is not base
                    and issubclass(obj, base)
                    and obj.__module__ == module.__name__
                    and not inspect.isabstract(obj)
                    and obj not in seen
                ):
                    seen.add(obj)
                    found.append(obj)
        return found

    def routers[T](self, name: str, base: type[T]) -> list[T]:
        """Find router instances in selected family modules, once by identity.

        Re-exports and overlapping roots are allowed. Unrelated files are not
        imported; missing business dependencies retain their original errors.
        The family type is supplied by the caller to isolate optional backends.
        """
        return self.instances(name, base)

    def instances[T](self, name: str, base: type[T]) -> list[T]:
        """Find declared objects once by identity in the selected family."""
        found: list[T] = []
        seen: set[int] = set()
        for module in self.modules(name):
            for _, value in inspect.getmembers(module):
                if isinstance(value, base) and id(value) not in seen:
                    seen.add(id(value))
                    found.append(value)
        return found
