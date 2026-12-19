/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package sdk is the contract between node-health-engine and its plugins.
//
// A plugin is any container whose main process reads a check Input and prints
// exactly one JSON Result line on stdout. The engine launches the plugin as a
// Pod on the node under test, hands it the Input through the NHE_INPUT
// environment variable and reads the Result back from the Pod logs.
//
// Exit code conventions:
//
//	0  the Result line on stdout is the verdict, whatever its Status is
//	other  the plugin could not finish; the engine records the run as Error
package sdk
