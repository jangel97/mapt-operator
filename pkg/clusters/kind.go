package clusters

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/mapt-oss/mapt-operator/api/v1alpha1"
	maptcontext "github.com/redhat-developer/mapt/pkg/manager/context"
	instancetypes "github.com/redhat-developer/mapt/pkg/provider/api/compute-request"
	spotTypes "github.com/redhat-developer/mapt/pkg/provider/api/spot"
	"github.com/redhat-developer/mapt/pkg/provider/aws/action/kind"
	utilKind "github.com/redhat-developer/mapt/pkg/targets/service/kind"
)

type KindProvisioner interface {
	Provision(ctx context.Context, cluster *v1alpha1.Kind) (*KindMetadata, error)
	Deprovision(ctx context.Context, cluster *v1alpha1.Kind) error
}

type kindClusterProvisioner struct {
	CloudCredentials *ProvisionCloudCredentials
}

func (p *kindClusterProvisioner) Provision(ctx context.Context, cluster *v1alpha1.Kind) (*KindMetadata, error) {
	if cluster.Status.ProvisionId == nil || *cluster.Status.ProvisionId == "" {
		return nil, fmt.Errorf("missing or empty Status.ProvisionId")
	}

	if _, ok := utilKind.KindK8sVersions[cluster.Spec.KindClusterConfig.KubernetesVersion]; !ok {
		var supported []string
		for version := range utilKind.KindK8sVersions {
			supported = append(supported, version)
		}
		return nil, fmt.Errorf(
			"mapt does not support Kubernetes version: %s (supported versions: %v)",
			cluster.Spec.KindClusterConfig.KubernetesVersion,
			supported,
		)
	}

	provisionID := *cluster.Status.ProvisionId
	if err := os.Mkdir(filepath.Join(".", provisionID), 0755); err != nil {
		return nil, fmt.Errorf("failed to create provision directory: %w", err)
	}

	ctxArgs := &maptcontext.ContextArgs{
		Context:      ctx,
		ProjectName:  cluster.Name,
		BackedURL:    p.buildBackendURL(provisionID),
		Tags:         cluster.Spec.MachineConfig.Tags,
		ForceDestroy: true,
	}

	kindArgs := &utilKind.KindArgs{
		Prefix:         cluster.Name,
		Arch:           cluster.Spec.MachineConfig.Architecture,
		ComputeRequest: p.buildComputeRequest(cluster),
		Version:        cluster.Spec.KindClusterConfig.KubernetesVersion,
		Spot: &spotTypes.SpotArgs{
			Spot:         true,
			IncreaseRate: *cluster.Spec.MachineConfig.SpotPriceIncreasePercentage,
		},
	}

	kindMetadataResults, err := kind.Create(ctxArgs, kindArgs)
	if err != nil {
		return nil, fmt.Errorf("failed to create kind cluster: %w", err)
	}

	// Handle pointer fields from KindResults
	var spotPrice float64
	if kindMetadataResults.SpotPrice != nil {
		spotPrice = *kindMetadataResults.SpotPrice
	}

	return &KindMetadata{
		Username:   *kindMetadataResults.Username,
		PrivateKey: *kindMetadataResults.PrivateKey,
		Host:       *kindMetadataResults.Host,
		Kubeconfig: *kindMetadataResults.Kubeconfig,
		SpotPrice:  spotPrice,
	}, nil
}

func (p *kindClusterProvisioner) Deprovision(ctx context.Context, cluster *v1alpha1.Kind) error {
	return kind.Destroy(&maptcontext.ContextArgs{
		Context:      ctx,
		ProjectName:  cluster.Name,
		BackedURL:    p.buildBackendURL(*cluster.Status.ProvisionId),
		ForceDestroy: true,
	})
}

func (p *kindClusterProvisioner) buildBackendURL(provisionID string) string {
	return fmt.Sprintf("s3://%s/mapt/kind/%s", p.CloudCredentials.S3BucketName, provisionID)
}

func (p *kindClusterProvisioner) buildComputeRequest(cluster *v1alpha1.Kind) *instancetypes.ComputeRequestArgs {
	if cluster.Spec.MachineConfig.GPU {
		return &instancetypes.ComputeRequestArgs{
			ComputeSizes: SupportedAwsGPUsInstances,
			Arch:         instancetypes.Amd64,
		}
	}

	return &instancetypes.ComputeRequestArgs{
		CPUs:      cluster.Spec.MachineConfig.CPUs,
		MemoryGib: cluster.Spec.MachineConfig.MemoryGiB,
		Arch:      instancetypes.Amd64,
	}
}
