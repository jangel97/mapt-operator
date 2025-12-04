package kind

import (
	"context"
	"errors"

	"github.com/mapt-oss/mapt-operator/pkg/clusters"
)

// MockProvisioner is a mock implementation of GenericMaptProvisioner for testing.
type MockProvisioner struct {
	MockProvision   func(ctx context.Context, cluster *clusters.MaptCluster) (*clusters.ClusterProvisionerMetadata, error)
	MockDeprovision func(ctx context.Context, cluster *clusters.MaptCluster) error
}

func (m *MockProvisioner) Provision(ctx context.Context, cluster *clusters.MaptCluster) (*clusters.ClusterProvisionerMetadata, error) {
	if m.MockProvision != nil {
		return m.MockProvision(ctx, cluster)
	}
	return nil, errors.New("MockProvision function was not implemented for this test")
}

func (m *MockProvisioner) Deprovision(ctx context.Context, cluster *clusters.MaptCluster) error {
	if m.MockDeprovision != nil {
		return m.MockDeprovision(ctx, cluster)
	}
	return errors.New("MockDeprovision function was not implemented for this test")
}
