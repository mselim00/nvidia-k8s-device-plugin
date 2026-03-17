/**
# Copyright (c) NVIDIA CORPORATION.  All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
**/

package plugin

import (
	"context"
	"fmt"
	"time"

	"github.com/NVIDIA/go-nvlib/pkg/nvlib/device"
	"github.com/NVIDIA/go-nvlib/pkg/nvlib/info"
	"github.com/NVIDIA/go-nvml/pkg/nvml"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/klog/v2"

	spec "github.com/NVIDIA/k8s-device-plugin/api/config/v1"
	"github.com/NVIDIA/k8s-device-plugin/api/v1alpha1"
	"github.com/NVIDIA/k8s-device-plugin/internal/cdi"
	"github.com/NVIDIA/k8s-device-plugin/internal/imex"
	"github.com/NVIDIA/k8s-device-plugin/internal/rm"
)

type options struct {
	infolib   info.Interface
	nvmllib   nvml.Interface
	devicelib device.Interface

	failOnInitError bool

	cdiHandler cdi.Interface
	config     *spec.Config

	deviceListStrategies spec.DeviceListStrategies

	imexChannels imex.Channels
}

// New a new set of plugins with the supplied options.
func New(ctx context.Context, infolib info.Interface, nvmllib nvml.Interface, devicelib device.Interface, opts ...Option) ([]Interface, error) {
	o := &options{
		infolib:   infolib,
		nvmllib:   nvmllib,
		devicelib: devicelib,
	}
	for _, opt := range opts {
		opt(o)
	}

	if o.config == nil {
		klog.Warning("no config provided, returning a null manager")
		return nil, nil
	}

	if o.cdiHandler == nil {
		o.cdiHandler = cdi.NewNullHandler()
	}

	resourceManagers, err := o.getResourceManagers()
	if err != nil {
		return nil, fmt.Errorf("failed to construct resource managers: %w", err)
	}

	var plugins []Interface
	for _, resourceManager := range resourceManagers {
		plugin, err := o.devicePluginForResource(ctx, resourceManager)
		if err != nil {
			return nil, fmt.Errorf("failed to create plugin: %w", err)
		}
		plugins = append(plugins, plugin)
	}
	return plugins, nil
}

// RepairFunc is called when a DeviceRepair is observed for a device on this node.
type RepairFunc func(repair *v1alpha1.DeviceRepair)

type repairManager struct {
	nodeName string
	stopCh   chan struct{}
	onRepair RepairFunc
}

// Stop shuts down the repair manager's informer.
func (r *repairManager) Stop() {
	close(r.stopCh)
}

func toDeviceRepair(obj interface{}) (*v1alpha1.DeviceRepair, error) {
	unstr, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return nil, fmt.Errorf("unexpected type %T", obj)
	}
	var dr v1alpha1.DeviceRepair
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(unstr.Object, &dr); err != nil {
		return nil, err
	}
	return &dr, nil
}

func (o *options) getRepairManager(ctx context.Context, nodeName string, onRepair RepairFunc) (*repairManager, error) {
	config, err := rest.InClusterConfig()
	if err != nil {
		loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
		kubeConfig := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, &clientcmd.ConfigOverrides{})
		config, err = kubeConfig.ClientConfig()
		if err != nil {
			return nil, fmt.Errorf("failed to get kube config: %w", err)
		}
	}

	dynClient, err := dynamic.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create dynamic client: %w", err)
	}

	gvr := schema.GroupVersionResource{
		Group:    v1alpha1.GroupVersion.Group,
		Version:  v1alpha1.GroupVersion.Version,
		Resource: "devicerepairs",
	}

	rm := &repairManager{
		nodeName: nodeName,
		stopCh:   make(chan struct{}),
		onRepair: onRepair,
	}

	_, controller := cache.NewInformerWithOptions(cache.InformerOptions{
		ListerWatcher: &cache.ListWatch{
			ListFunc: func(opts metav1.ListOptions) (runtime.Object, error) {
				return dynClient.Resource(gvr).List(context.TODO(), opts)
			},
			WatchFunc: func(opts metav1.ListOptions) (watch.Interface, error) {
				return dynClient.Resource(gvr).Watch(context.TODO(), opts)
			},
		},
		ResyncPeriod: 30 * time.Second,
		Handler: cache.ResourceEventHandlerFuncs{
			AddFunc: func(obj interface{}) {
				dr, err := toDeviceRepair(obj)
				if err != nil {
					klog.Errorf("failed to convert DeviceRepair: %v", err)
					return
				}
				klog.Infof("DeviceRepair ADDED: %s/%s (device=%s)", dr.Namespace, dr.Name, dr.Spec.DeviceID)
				rm.onRepair(dr)
			},
			UpdateFunc: func(_, newObj interface{}) {
				dr, err := toDeviceRepair(newObj)
				if err != nil {
					klog.Errorf("failed to convert DeviceRepair: %v", err)
					return
				}
				klog.Infof("DeviceRepair UPDATED: %s/%s phase=%s", dr.Namespace, dr.Name, dr.Status.Phase)
				rm.onRepair(dr)
			},
		}})

	go controller.RunWithContext(ctx)
	cache.WaitForCacheSync(rm.stopCh, controller.HasSynced)

	klog.Infof("Repair manager started for node %s", nodeName)
	return rm, nil
}

// getResourceManager constructs a set of resource managers.
// Each resource manager maps to a specific named extended resource and may
// include full GPUs or MIG devices.
func (o *options) getResourceManagers() ([]rm.ResourceManager, error) {
	strategy := o.resolveStrategy(*o.config.Flags.DeviceDiscoveryStrategy)
	switch strategy {
	case "nvml":
		ret := o.nvmllib.Init()
		if ret != nvml.SUCCESS {
			klog.Errorf("Failed to initialize NVML: %v.", ret)
			klog.Errorf("If this is a GPU node, did you set the docker default runtime to `nvidia`?")
			klog.Errorf("You can check the prerequisites at: https://github.com/NVIDIA/k8s-device-plugin#prerequisites")
			klog.Errorf("You can learn how to set the runtime at: https://github.com/NVIDIA/k8s-device-plugin#quick-start")
			klog.Errorf("If this is not a GPU node, you should set up a toleration or nodeSelector to only deploy this plugin on GPU nodes")
			if o.failOnInitError {
				return nil, fmt.Errorf("nvml init failed: %v", ret)
			}
			klog.Warningf("nvml init failed: %v", ret)
			return nil, nil
		}
		defer func() {
			_ = o.nvmllib.Shutdown()
		}()

		return rm.NewNVMLResourceManagers(o.infolib, o.nvmllib, o.devicelib, o.config)
	case "tegra":
		return rm.NewTegraResourceManagers(o.config)
	default:
		klog.Errorf("Incompatible strategy detected %v", strategy)
		klog.Error("If this is a GPU node, did you configure the NVIDIA Container Toolkit?")
		klog.Error("You can check the prerequisites at: https://github.com/NVIDIA/k8s-device-plugin#prerequisites")
		klog.Error("You can learn how to set the runtime at: https://github.com/NVIDIA/k8s-device-plugin#quick-start")
		klog.Error("If this is not a GPU node, you should set up a toleration or nodeSelector to only deploy this plugin on GPU nodes")
		if o.failOnInitError {
			return nil, fmt.Errorf("invalid device discovery strategy")
		}
		return nil, nil
	}
}

func (o *options) resolveStrategy(strategy string) string {
	if strategy != "" && strategy != "auto" {
		return strategy
	}

	platform := o.infolib.ResolvePlatform()
	switch platform {
	case info.PlatformNVML, info.PlatformWSL:
		return "nvml"
	case info.PlatformTegra:
		return "tegra"
	}
	return strategy
}
