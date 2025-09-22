package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer/yaml"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/tools/clientcmd"
)

func newUnstructuredClientFromEnv() (dynamic.Interface, error) {
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	configOverrides := &clientcmd.ConfigOverrides{}
	kubeConfig := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, configOverrides)

	config, err := kubeConfig.ClientConfig()
	if err != nil {
		return nil, err
	}

	clientset, err := dynamic.NewForConfig(config)
	if err != nil {
		return nil, err
	}

	return clientset, nil
}

func applyAndWait(client dynamic.Interface, in []byte) error {
	// Create unstructured object from in.
	obj := &unstructured.Unstructured{}
	dec := yaml.NewDecodingSerializer(unstructured.UnstructuredJSONScheme)
	_, gvk, err := dec.Decode(in, nil, obj)
	if err != nil {
		return fmt.Errorf("error decoding yaml: %w", err)
	}

	// This is a bit of a hack to get the resource name from the kind.
	// A more robust way would be to use the discovery client and a RESTMapper.
	resource := strings.ToLower(gvk.Kind) + "s"
	gvr := schema.GroupVersionResource{
		Group:    gvk.Group,
		Version:  gvk.Version,
		Resource: resource,
	}

	namespace := obj.GetNamespace()
	if namespace == "" {
		namespace = "default"
	}
	name := obj.GetName()
	if name == "" {
		return fmt.Errorf("object name is empty")
	}

	resourceInterface := client.Resource(gvr).Namespace(namespace)

	// Apply it.
	fmt.Printf("Applying %s %s/%s\n", gvk.Kind, namespace, name)
	_, err = resourceInterface.Apply(context.TODO(), name, obj, metav1.ApplyOptions{FieldManager: "benchrunner", Force: true})
	if err != nil {
		return fmt.Errorf("error applying resource: %w", err)
	}

	// watch the resource and return when it has condition
	// AllPodRunningAndReadyFirstTime=True.
	fmt.Printf("Waiting for %s %s/%s to be ready...\n", gvk.Kind, namespace, name)
	//initialEvents := true
	watcher, err := resourceInterface.Watch(context.TODO(), metav1.ListOptions{
		FieldSelector: "metadata.name=" + name,
		//SendInitialEvents:    &initialEvents,
		//ResourceVersionMatch: metav1.ResourceVersionMatchNotOlderThan,
	})
	if err != nil {
		return fmt.Errorf("error watching resource: %w", err)
	}
	defer watcher.Stop()

	// Add a timeout to the watch
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	for {
		select {
		case <-ctx.Done():
			return fmt.Errorf("timed out waiting for resource to become ready")
		case event, ok := <-watcher.ResultChan():
			if !ok {
				return fmt.Errorf("watch channel closed unexpectedly")
			}

			if event.Type == watch.Error {
				return fmt.Errorf("watch error: %v", event.Object)
			}

			cluster, ok := event.Object.(*unstructured.Unstructured)
			if !ok {
				continue
			}

			conditions, found, err := unstructured.NestedSlice(cluster.Object, "status", "conditions")
			if err != nil || !found {
				continue
			}

			for _, c := range conditions {
				condition, ok := c.(map[string]interface{})
				if !ok {
					continue
				}

				ctype, _ := condition["type"].(string)
				status, _ := condition["status"].(string)

				if ctype == "RayClusterProvisioned" && status == "True" {
					fmt.Printf("%s %s/%s is ready.\n", gvk.Kind, namespace, name)
					return nil // Success
				}
			}
		}
	}
}

func deleteCluster(client dynamic.Interface, in []byte) error {
	// Create unstructured object from in.
	obj := &unstructured.Unstructured{}
	dec := yaml.NewDecodingSerializer(unstructured.UnstructuredJSONScheme)
	_, gvk, err := dec.Decode(in, nil, obj)
	if err != nil {
		return fmt.Errorf("error decoding yaml: %w", err)
	}

	// This is a bit of a hack to get the resource name from the kind.
	// A more robust way would be to use the discovery client and a RESTMapper.
	resource := strings.ToLower(gvk.Kind) + "s"
	gvr := schema.GroupVersionResource{
		Group:    gvk.Group,
		Version:  gvk.Version,
		Resource: resource,
	}

	namespace := obj.GetNamespace()
	if namespace == "" {
		namespace = "default"
	}
	name := obj.GetName()
	if name == "" {
		return fmt.Errorf("object name is empty")
	}

	resourceInterface := client.Resource(gvr).Namespace(namespace)

	fmt.Printf("Deleting %s %s/%s\n", gvk.Kind, namespace, name)
	err = resourceInterface.Delete(context.TODO(), name, metav1.DeleteOptions{})
	if err != nil {
		return fmt.Errorf("error deleting resource: %w", err)
	}

	// watch to ensure it is deleted.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	for ctx.Err() == nil {
		_, err := resourceInterface.Get(context.TODO(), name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		} else if err != nil {
			fmt.Fprintf(os.Stderr, "can't tell if object is deleted: %v\n", err)
		}
	}
	return fmt.Errorf("timed out waiting for deletion")
}
