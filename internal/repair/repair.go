package repair

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os/exec"
	"strings"
	"time"

	"github.com/NVIDIA/k8s-device-plugin/api/v1alpha1"
	"github.com/NVIDIA/k8s-device-plugin/internal/plugin"
	"github.com/NVIDIA/k8s-device-plugin/internal/rm"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/klog/v2"
	pluginapi "k8s.io/kubelet/pkg/apis/deviceplugin/v1beta1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type repairManager struct {
	dynamicClient dynamic.Interface
	deviceStore   cache.Store
	plugins       []plugin.Interface
}

var repairGVR = schema.GroupVersionResource{
	Group:    v1alpha1.GroupVersion.Group,
	Version:  v1alpha1.GroupVersion.Version,
	Resource: "devicerepairs",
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

func getK8sConfig() (*rest.Config, error) {
	config, err := rest.InClusterConfig()
	if err != nil {
		loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
		kubeConfig := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, &clientcmd.ConfigOverrides{})
		config, err = kubeConfig.ClientConfig()
		if err != nil {
			return nil, fmt.Errorf("failed to get kube config: %w", err)
		}
	}
	return config, err
}

func NewRepairManager(ctx context.Context, plugins []plugin.Interface) (*repairManager, error) {
	config, err := getK8sConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to get kube config: %w", err)
	}
	dynClient, err := dynamic.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create kubernetes dynamic client: %w", err)
	}

	deviceStore, controller := cache.NewInformerWithOptions(cache.InformerOptions{
		ListerWatcher: &cache.ListWatch{
			ListFunc: func(opts metav1.ListOptions) (runtime.Object, error) {
				return dynClient.Resource(repairGVR).List(context.TODO(), opts)
			},
			WatchFunc: func(opts metav1.ListOptions) (watch.Interface, error) {
				return dynClient.Resource(repairGVR).Watch(context.TODO(), opts)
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
			},
			UpdateFunc: func(_, newObj interface{}) {
				dr, err := toDeviceRepair(newObj)
				if err != nil {
					klog.Errorf("failed to convert DeviceRepair: %v", err)
					return
				}
				klog.Infof("DeviceRepair UPDATED: %s/%s phase=%s", dr.Namespace, dr.Name, dr.Status.Phase)
			},
			DeleteFunc: func(obj interface{}) {
				dr, err := toDeviceRepair(obj)
				if err != nil {
					klog.Errorf("failed to convert DeviceRepair: %v", err)
					return
				}
				klog.Infof("DeviceRepair DELETED: %s/%s (device=%s)", dr.Namespace, dr.Name, dr.Spec.DeviceID)
			},
		}})

	go controller.RunWithContext(ctx)
	if synced := cache.WaitForNamedCacheSyncWithContext(ctx, controller.HasSynced); synced == false {
		return nil, errors.New("failed to sync DeviceRepair cache")
	}

	return &repairManager{
		dynamicClient: dynClient,
		deviceStore:   deviceStore,
		plugins:       plugins,
	}, nil
}

func (rm repairManager) isDeviceManagedByPlugin(deviceID string) (plugin.Interface, *rm.Device, bool) {
	for _, plugin := range rm.plugins {
		for _, device := range plugin.Devices() {
			if device.ID == deviceID {
				return plugin, device, true
			}
		}
	}
	return nil, nil, false
}

func (rm repairManager) HandleBackground(ctx context.Context) {
	go func() {
		select {
		case <-ctx.Done():
			return
		case <-time.After(30 * time.Second):
			log.Printf("Starting repair deadline")
			for _, deviceRepairIface := range rm.deviceStore.List() {
				unstructuredDeviceRepair := deviceRepairIface.(*unstructured.Unstructured)
				var deviceRepair v1alpha1.DeviceRepair
				if err := runtime.DefaultUnstructuredConverter.FromUnstructured(unstructuredDeviceRepair.Object, &deviceRepair); err != nil {
					log.Print("Failed to serialize device repair: %w", err)
					continue
				}

				log.Printf("Checking repair for device %s", deviceRepair.Spec.DeviceID)
				if deviceRepair.Status.Phase != v1alpha1.DeviceRepairPending && deviceRepair.Status.Phase != "" {
					log.Print("Device was already handled")
					continue
				}

				plugin, device, isManaged := rm.isDeviceManagedByPlugin(deviceRepair.Spec.DeviceID)
				if !isManaged {
					log.Print("Device is not managed by this plugin")
					continue
				}

				if device.Health != pluginapi.Unhealthy {
					log.Print("Marked device as unhealthy!")
					device.Health = pluginapi.Unhealthy
					plugin.ReportHealthChange(device)
				}

				log.Print("Repairing device..")
				patch := client.MergeFrom(deviceRepair.DeepCopy())
				args := fmt.Sprintf("--gpu-reset -i %s", deviceRepair.Spec.DeviceID)
				out, err := exec.Command("nvidia-smi", strings.Split(args, " ")...).CombinedOutput()
				if err != nil {
					log.Printf("Failed to run command 'nvidia-smi' with args %q: %s", args, out)
					deviceRepair.Status.Phase = v1alpha1.DeviceRepairFailed
				} else {
					log.Printf("Successfully reset device %q", deviceRepair.Spec.DeviceID)
					deviceRepair.Status.Phase = v1alpha1.DeviceRepairSucceeded
				}

				patchData, err := patch.Data(deviceRepair.DeepCopy())
				if err != nil {
					log.Printf("Failed to generate patch data: %v", err)
				}
				_, err = rm.dynamicClient.Resource(repairGVR).Namespace(deviceRepair.Namespace).Patch(ctx, deviceRepair.Name, types.MergePatchType, patchData, metav1.PatchOptions{})
				if err != nil {
					log.Printf("Failed to patch status: %v", err)
				}
			}
		}
	}()
}
