package apis

import (
	_ "embed"

	"github.com/awslabs/operatorpkg/object"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
)

const (
	Group              = "nvidia.com"
	CompatibilityGroup = "compatibility." + Group
)

//go:generate go tool controller-gen crd object:headerFile="../hack/boilerplate.go.txt" paths="./..." output:crd:artifacts:config=crds
var (
	//go:embed crds/nvidia.com_devicerepairs.yaml
	DeviceRepairCRD []byte
	CRDs            = []*apiextensionsv1.CustomResourceDefinition{
		object.Unmarshal[apiextensionsv1.CustomResourceDefinition](DeviceRepairCRD),
	}
)
