#!/bin/sh
#
# Makes a Python version supported by XManager (3.10+) available as $PYTHON.
# Must be sourced so that $PYTHON is visible to the other setup scripts.

# Copyright 2021 DeepMind Technologies Limited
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

sudo apt-get update
if python3 -c 'import sys; sys.exit(sys.version_info < (3, 10))' 2>/dev/null; then
  PYTHON=python3
  sudo apt-get install -y python3-pip
else
  # Install alongside, not instead of, the system python3 that apt depends on.
  sudo apt-get install -y software-properties-common
  sudo add-apt-repository -y ppa:deadsnakes/ppa
  sudo apt-get update
  sudo apt-get install -y python3.11 python3.11-venv
  PYTHON=python3.11
  "${PYTHON}" -m ensurepip --user
fi
export PYTHON

"${PYTHON}" -m pip install --user --upgrade pip
