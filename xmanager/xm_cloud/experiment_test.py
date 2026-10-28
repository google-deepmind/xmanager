# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import asyncio
import os
from typing import Any
from unittest import mock

from absl.testing import absltest
from absl.testing import parameterized
from xmanager import xm
from xmanager.xm import id_predictor as xm_id_predictor
from xmanager.xm_cloud import executor as xm_cloud_executor
from xmanager.xm_cloud import experiment
from xmanager.xm_local import executables

from google.longrunning import operations_pb2
from xmanager_cloud.experiment_state_server import experiment_state_api
from xmanager_cloud.experiment_state_server.proto import api_pb2 as experiment_state_service_pb2
from xmanager_cloud.experiment_state_server.proto import experiment_pb2
from xmanager_cloud.experiment_state_server.proto import url_pb2
from xmanager_cloud.experiment_state_server.proto import work_unit_pb2

# Suppress git executable warning/errors in sandboxed test environments.
os.environ['GIT_PYTHON_REFRESH'] = 'quiet'

_EXPERIMENT_NAME = 'experiments/123'
_URL_A = url_pb2.Url(url='https://a.example.com', display_name='A')
_URL_B = url_pb2.Url(url='https://b.example.com', display_name='B')
_URL_C = url_pb2.Url(url='https://c.example.com', display_name='C')


class _FakeUpdateWorkUnit:
  """Fakes UpdateWorkUnit following AIP-134, like the real ESS server.

  Only the fields in the update mask are merged into the stored work unit, and
  the full stored work unit is returned. Fields are merged manually so that the
  fake does not depend on proto reflection, which some proto builds lack.
  """

  def __init__(self, settings: experiment.WorkUnitSettings):
    self._stored = {
        'priority': settings.priority,
        'urls': list(settings.urls or []),
        'tags': list(settings.tags or []),
        'notes': settings.notes or '',
    }

  def __call__(
      self, request: experiment_state_service_pb2.UpdateWorkUnitRequest
  ) -> work_unit_pb2.WorkUnit:
    for path in request.update_mask.paths:
      value = getattr(request.work_unit, path)
      self._stored[path] = list(value) if path in ('urls', 'tags') else value
    return work_unit_pb2.WorkUnit(name=request.work_unit.name, **self._stored)


def _create_stub(
    settings: experiment.WorkUnitSettings | None = None,
) -> mock.MagicMock:
  """Returns a fake ESS stub whose stored work unit is seeded from settings."""
  stub = mock.create_autospec(
      experiment_state_api.ExperimentStateGRpcApi, instance=True
  )
  stub.update_work_unit.side_effect = _FakeUpdateWorkUnit(
      settings or experiment.WorkUnitSettings()
  )
  return stub


def _create_experiment(
    stub: mock.MagicMock,
) -> experiment.XManagerCloudExperiment:
  """Returns an experiment `experiments/123` backed by the given stub."""
  return experiment.XManagerCloudExperiment(
      experiment_state_stub=stub,
      experiment_proto=experiment_pb2.Experiment(name=_EXPERIMENT_NAME),
      id_predictor=xm_id_predictor.Predictor(1),
  )


def _create_work_unit(
    stub: mock.MagicMock,
    settings: experiment.WorkUnitSettings,
) -> experiment.XManagerCloudWorkUnit:
  """Returns a not yet updated work unit created with the given settings."""
  exp = _create_experiment(stub)
  return experiment.XManagerCloudWorkUnit(
      experiment=exp,
      create_task=mock.MagicMock(),
      experiment_state_stub=stub,
      settings=settings,
      work_unit_id_predictor=xm_id_predictor.Predictor(1),
  )


def _create_job() -> xm.Job:
  """Returns a minimal XMC job."""
  return xm.Job(
      name='job',
      executable=executables.GoogleContainerRegistryImage(
          name='image',
          image_path='gcr.io/project/image:latest',
      ),
      executor=xm_cloud_executor.KubernetesJobExecutor(
          requirements=xm.JobRequirements(
              resources={
                  xm.ResourceType.CPU: 1,
                  xm.ResourceType.MEMORY: xm.GiB,
              },
          ),
      ),
  )


def _sent_work_unit(stub: mock.MagicMock) -> work_unit_pb2.WorkUnit:
  """Returns the work unit sent in the last UpdateWorkUnit request."""
  (request,), _ = stub.update_work_unit.call_args
  return request.work_unit


class WorkUnitTagsAndUrlsTest(parameterized.TestCase):

  def test_add_urls_without_initial_urls(self):
    stub = _create_stub()
    work_unit = _create_work_unit(stub, experiment.WorkUnitSettings())

    work_unit.add_urls([_URL_A])

    self.assertSequenceEqual(_sent_work_unit(stub).urls, [_URL_A])

  def test_add_urls_appends_to_initial_settings_urls(self):
    settings = experiment.WorkUnitSettings(urls=[_URL_A])
    stub = _create_stub(settings)
    work_unit = _create_work_unit(stub, settings)

    work_unit.add_urls([_URL_B])

    self.assertSequenceEqual(_sent_work_unit(stub).urls, [_URL_A, _URL_B])

  def test_add_urls_twice_keeps_previously_added_urls(self):
    settings = experiment.WorkUnitSettings(urls=[_URL_A])
    stub = _create_stub(settings)
    work_unit = _create_work_unit(stub, settings)

    work_unit.add_urls([_URL_B])
    work_unit.add_urls([_URL_C])

    self.assertSequenceEqual(
        _sent_work_unit(stub).urls, [_URL_A, _URL_B, _URL_C]
    )

  def test_add_urls_after_other_update_keeps_initial_urls(self):
    settings = experiment.WorkUnitSettings(urls=[_URL_A])
    stub = _create_stub(settings)
    work_unit = _create_work_unit(stub, settings)

    work_unit.set_notes('x')
    work_unit.add_urls([_URL_B])

    self.assertSequenceEqual(_sent_work_unit(stub).urls, [_URL_A, _URL_B])

  @parameterized.named_parameters(
      dict(testcase_name='no_initial_urls', initial_urls=None, expected=[]),
      dict(
          testcase_name='initial_urls',
          initial_urls=[_URL_A, _URL_B],
          expected=[_URL_B],
      ),
  )
  def test_remove_urls(
      self,
      initial_urls: list[url_pb2.Url] | None,
      expected: list[url_pb2.Url],
  ):
    settings = experiment.WorkUnitSettings(urls=initial_urls)
    stub = _create_stub(settings)
    work_unit = _create_work_unit(stub, settings)

    work_unit.remove_urls([_URL_A])

    self.assertSequenceEqual(_sent_work_unit(stub).urls, expected)

  def test_remove_urls_after_add_urls(self):
    stub = _create_stub()
    work_unit = _create_work_unit(stub, experiment.WorkUnitSettings())

    work_unit.add_urls([_URL_A, _URL_B])
    work_unit.remove_urls([_URL_A])

    self.assertSequenceEqual(_sent_work_unit(stub).urls, [_URL_B])

  @parameterized.named_parameters(
      dict(testcase_name='no_initial_tags', initial_tags=None, expected=['b']),
      dict(
          testcase_name='initial_tags', initial_tags=['a'], expected=['a', 'b']
      ),
  )
  def test_add_tags(self, initial_tags: list[str] | None, expected: list[str]):
    settings = experiment.WorkUnitSettings(tags=initial_tags)
    stub = _create_stub(settings)
    work_unit = _create_work_unit(stub, settings)

    work_unit.add_tags(['b'])

    self.assertSequenceEqual(_sent_work_unit(stub).tags, expected)

  def test_add_tags_twice_keeps_previously_added_tags(self):
    stub = _create_stub()
    work_unit = _create_work_unit(stub, experiment.WorkUnitSettings())

    work_unit.add_tags(['a'])
    work_unit.add_tags(['b'])

    self.assertSequenceEqual(_sent_work_unit(stub).tags, ['a', 'b'])

  def test_add_tags_after_other_update_keeps_initial_tags(self):
    settings = experiment.WorkUnitSettings(tags=['a'])
    stub = _create_stub(settings)
    work_unit = _create_work_unit(stub, settings)

    work_unit.set_notes('x')
    work_unit.add_tags(['b'])

    self.assertSequenceEqual(_sent_work_unit(stub).tags, ['a', 'b'])

  @parameterized.named_parameters(
      dict(testcase_name='no_initial_tags', initial_tags=None, expected=[]),
      dict(
          testcase_name='initial_tags', initial_tags=['a', 'b'], expected=['b']
      ),
  )
  def test_remove_tags(
      self, initial_tags: list[str] | None, expected: list[str]
  ):
    settings = experiment.WorkUnitSettings(tags=initial_tags)
    stub = _create_stub(settings)
    work_unit = _create_work_unit(stub, settings)

    work_unit.remove_tags(['a'])

    self.assertSequenceEqual(_sent_work_unit(stub).tags, expected)

  def test_remove_tags_after_add_tags(self):
    stub = _create_stub()
    work_unit = _create_work_unit(stub, experiment.WorkUnitSettings())

    work_unit.add_tags(['a', 'b'])
    work_unit.remove_tags(['a'])

    self.assertSequenceEqual(_sent_work_unit(stub).tags, ['b'])


class AddAndWaitTest(absltest.TestCase):

  def test_returns_launched_work_unit(self):
    settings = experiment.WorkUnitSettings(urls=[_URL_A])
    stub = _create_stub(settings)
    stub.create_work_unit.return_value = operations_pb2.Operation(
        name=f'{_EXPERIMENT_NAME}/workUnits/7/operations/op'
    )
    exp = _create_experiment(stub)

    # Job conversion is not under test (and needs real protos), so skip it.
    with mock.patch.object(
        experiment, '_convert_job_group_to_ess_job_set', return_value=[]
    ):
      with exp:
        work_unit = exp.add_and_wait(_create_job(), settings=settings)
        work_unit.add_urls([_URL_B])

    self.assertIsInstance(work_unit, experiment.XManagerCloudWorkUnit)
    self.assertEqual(work_unit.work_unit_id, 7)
    self.assertEqual(
        work_unit.experiment_unit_name, f'{_EXPERIMENT_NAME}/workUnits/7'
    )
    stub.create_work_unit.assert_called_once()
    self.assertSequenceEqual(_sent_work_unit(stub).urls, [_URL_A, _URL_B])

  def test_defaults_settings_when_omitted(self):
    stub = _create_stub()
    stub.create_work_unit.return_value = operations_pb2.Operation(
        name=f'{_EXPERIMENT_NAME}/workUnits/1/operations/op'
    )
    exp = _create_experiment(stub)

    # Job conversion is not under test (and needs real protos), so skip it.
    with mock.patch.object(
        experiment, '_convert_job_group_to_ess_job_set', return_value=[]
    ):
      with exp:
        work_unit = exp.add_and_wait(_create_job())

    self.assertEqual(work_unit.work_unit_id, 1)
    stub.create_work_unit.assert_called_once()

  def test_propagates_launch_exception(self):
    async def _failing_launch(*args: Any, **kwargs: Any) -> None:
      del args, kwargs  # Unused.
      raise ValueError('launch failed')

    exp = _create_experiment(_create_stub())
    add_and_wait_error = None

    with mock.patch.object(
        experiment.XManagerCloudWorkUnit, '_launch_job_group', _failing_launch
    ):
      # The experiment context also re-raises the failed launch on exit.
      with self.assertRaisesRegex(ValueError, 'launch failed'):
        with exp:
          try:
            exp.add_and_wait(
                _create_job(), settings=experiment.WorkUnitSettings()
            )
          except ValueError as e:
            add_and_wait_error = e

    self.assertIsInstance(add_and_wait_error, ValueError)
    self.assertEqual(str(add_and_wait_error), 'launch failed')

  def test_raises_timeout_error(self):
    launch_released = asyncio.Event()

    async def _blocked_launch(*args: Any, **kwargs: Any) -> None:
      del args, kwargs  # Unused.
      await launch_released.wait()

    exp = _create_experiment(_create_stub())

    with mock.patch.object(
        experiment.XManagerCloudWorkUnit, '_launch_job_group', _blocked_launch
    ):
      with exp:
        try:
          with self.assertRaises(TimeoutError):
            exp.add_and_wait(
                _create_job(),
                settings=experiment.WorkUnitSettings(),
                timeout=0.1,
            )
        finally:
          # Unblock the launch so that exiting the experiment does not hang.
          exp._event_loop.call_soon_threadsafe(launch_released.set)  # pylint: disable=protected-access

  def test_raises_runtime_error_outside_experiment_context(self):
    exp = _create_experiment(_create_stub())

    with self.assertRaisesRegex(RuntimeError, 'with experiment:'):
      exp.add_and_wait(_create_job(), settings=experiment.WorkUnitSettings())

  def test_succeeds_from_worker_thread_in_async_context(self):
    stub = _create_stub()
    stub.create_work_unit.return_value = operations_pb2.Operation(
        name=f'{_EXPERIMENT_NAME}/workUnits/3/operations/op'
    )
    exp = _create_experiment(stub)

    async def _add_and_wait_in_worker_thread() -> (
        experiment.XManagerCloudWorkUnit
    ):
      async with exp:
        return await asyncio.to_thread(exp.add_and_wait, _create_job())

    # Job conversion is not under test (and needs real protos), so skip it.
    with mock.patch.object(
        experiment, '_convert_job_group_to_ess_job_set', return_value=[]
    ):
      work_unit = asyncio.run(_add_and_wait_in_worker_thread())

    self.assertEqual(work_unit.work_unit_id, 3)

  def test_raises_runtime_error_on_experiment_event_loop(self):
    exp = _create_experiment(_create_stub())

    async def _add_and_wait_in_async_context() -> None:
      async with exp:
        exp.add_and_wait(_create_job(), settings=experiment.WorkUnitSettings())

    with self.assertRaisesRegex(RuntimeError, r'await experiment\.add'):
      asyncio.run(_add_and_wait_in_async_context())


if __name__ == '__main__':
  absltest.main()
