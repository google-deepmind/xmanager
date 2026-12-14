#!/bin/bash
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
#
# Builds the XManager PyPI sdist and wheel packages.

set -e

# Determine the workspace root directory (assuming script is run from or located at setup_scripts/build_pypi.sh)
SOURCE_ROOT_DIR="$(realpath "$(dirname "$0")/..")"
cd "${SOURCE_ROOT_DIR}"

# Specify the Python version to use for the release build.
PYTHON_CMD="${PYTHON_CMD:-python3}"

VENV_DIR="/tmp/xm_build_venv"

cleanup() {
  echo "Cleaning up temporary build artifacts..."
  rm -rf "${SOURCE_ROOT_DIR}/build" \
         "${SOURCE_ROOT_DIR}/xmanager.egg-info" \
         "${VENV_DIR}"
}
trap cleanup EXIT

echo "Creating and activating virtual environment at ${VENV_DIR}..."
rm -rf "${VENV_DIR}"
$PYTHON_CMD -m venv "${VENV_DIR}"
source "${VENV_DIR}/bin/activate"

echo "Installing packaging dependencies..."
pip install --upgrade pip build twine

echo "Building sdist and wheel packages..."
python3 -m build

echo "Build completed successfully! Packages are available in dist/"
