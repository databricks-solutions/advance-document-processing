#!/usr/bin/env bash
# Install the document-processing factory (pipeline-intake + component skills) and the forge release it pins.
FACTORY_VERSION=""                                       # release tag; tools/build_release.py stamps it (empty in a checkout)
FACTORY_GITHUB="databricks-solutions/advance-document-processing"
FACTORY_SHA256=""                                        # SHA-256 of factory-skills-<tag>.tar.gz; stamped with it
FORGE_VERSION=""                                         # the forge release this factory release pins (FORGE_PIN)
FORGE_GITHUB=""
FORGE_INSTALLER_SHA256=""                                # SHA-256 of that forge release's install.sh
