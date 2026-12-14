"""XManager launch API implementation for XManager on Cloud."""

import importlib
import importlib.abc
import importlib.machinery
import importlib.util
import sys
import warnings

_MIGRATION_MESSAGE = (
    'xmanager.xm_cloud moved to the standalone `xmanager-cloud` package in '
    'xmanager 0.9.0.\n'
    'Install it with:\n'
    '  pip install xmanager-cloud\n'
    'If upgrading an existing environment from xmanager < 0.9.0, run:\n'
    '  pip install -U "xmanager>=0.9.0" && '
    'pip install --force-reinstall --no-deps xmanager-cloud\n'
    'Existing `from xmanager import xm_cloud` imports will then keep working '
    '(with a DeprecationWarning); migrate to `import xm_cloud` and the `xmc` '
    'CLI before the shim is removed.'
)

try:
  _xm_cloud = importlib.import_module('xm_cloud')
except ModuleNotFoundError as exc:
  if exc.name == 'xm_cloud':
    raise ImportError(_MIGRATION_MESSAGE) from exc
  raise

warnings.warn(
    'Importing `xmanager.xm_cloud` is deprecated as of xmanager 0.9.0; '
    'install `xmanager-cloud` and use `import xm_cloud` instead.',
    DeprecationWarning,
    stacklevel=2,
)


class _XmCloudSubmoduleLoader(importlib.abc.Loader):
  """Redirects `xmanager.xm_cloud.<submod>` imports to `xm_cloud.<submod>`."""

  def __init__(self, target_name: str):
    self._target_name = target_name
    self._original_spec = None

  def create_module(self, spec):
    module = importlib.import_module(self._target_name)
    self._original_spec = getattr(module, '__spec__', None)
    sys.modules[spec.name] = module
    return module

  def exec_module(self, module):
    # Restore the canonical module's __spec__, which Python's import machinery
    # overwrites with the alias spec after create_module returns.
    if self._original_spec is not None:
      module.__spec__ = self._original_spec


class _XmCloudSubmoduleFinder(importlib.abc.MetaPathFinder):
  """Finds `xmanager.xm_cloud.*` submodules in top-level `xm_cloud.*`."""

  _PREFIX = 'xmanager.xm_cloud.'

  def find_spec(self, fullname, path=None, target=None):
    del path, target
    if not fullname.startswith(self._PREFIX):
      return None
    target_name = 'xm_cloud.' + fullname[len(self._PREFIX) :]
    try:
      target_spec = importlib.util.find_spec(target_name)
    except ModuleNotFoundError:
      return None
    if target_spec is None:
      return None
    return importlib.machinery.ModuleSpec(
        fullname,
        _XmCloudSubmoduleLoader(target_name),
        is_package=target_spec.submodule_search_locations is not None,
    )


if not any(
    isinstance(finder, _XmCloudSubmoduleFinder) for finder in sys.meta_path
):
  sys.meta_path.insert(0, _XmCloudSubmoduleFinder())


def __getattr__(name: str):
  if hasattr(_xm_cloud, name):
    return getattr(_xm_cloud, name)
  try:
    return importlib.import_module(f'xm_cloud.{name}')
  except ModuleNotFoundError as exc:
    if exc.name == f'xm_cloud.{name}':
      raise AttributeError(
          f"module 'xmanager.xm_cloud' has no attribute {name!r}"
      ) from exc
    raise


def __dir__():
  return sorted(set(globals()) | set(dir(_xm_cloud)))
