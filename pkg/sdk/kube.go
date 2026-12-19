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

package sdk

import (
	"fmt"
	"os"

	kubernetes "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// KubernetesClient returns a clientset for the cluster the plugin runs in.
//
// Inside a Pod it uses the in-cluster config, so the plugin Pod needs
// spec.pod.serviceAccountName set on its Plugin and an RBAC binding for
// whatever it touches. Outside a cluster it uses --kubeconfig, then the
// regular kubeconfig locations.
func KubernetesClient() (kubernetes.Interface, error) {
	cfg, err := RESTConfig()
	if err != nil {
		return nil, err
	}
	return kubernetes.NewForConfig(cfg)
}

// RESTConfig returns the REST config KubernetesClient is built from.
func RESTConfig() (*rest.Config, error) {
	if flagKubeconfig != "" {
		cfg, err := clientcmd.BuildConfigFromFlags("", flagKubeconfig)
		if err != nil {
			return nil, fmt.Errorf("building config from --kubeconfig: %w", err)
		}
		return cfg, nil
	}
	if _, ok := os.LookupEnv("KUBERNETES_SERVICE_HOST"); ok {
		cfg, err := rest.InClusterConfig()
		if err != nil {
			return nil, fmt.Errorf("building in-cluster config: %w", err)
		}
		return cfg, nil
	}
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		clientcmd.NewDefaultClientConfigLoadingRules(),
		&clientcmd.ConfigOverrides{},
	).ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("building config from kubeconfig: %w", err)
	}
	return cfg, nil
}
