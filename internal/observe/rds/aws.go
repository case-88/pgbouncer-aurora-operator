// §5.8 · internal/observe/rds · aws-sdk-go-v2 어댑터
//
// SDK 타입은 이 파일 밖으로 나가지 않는다. 페이지 하나가 호출 하나다(MaxRecords 100, Marker).
package rds

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	awsrds "github.com/aws/aws-sdk-go-v2/service/rds"
	"github.com/aws/aws-sdk-go-v2/service/rds/types"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// AWSAPI 는 실제 RDS client 다.
type AWSAPI struct{ client *awsrds.Client }

// NewAWSAPI 는 기본 자격 사슬(IRSA·환경 변수·profile)로 client 를 만든다. region 이 비면 SDK 기본값이다.
func NewAWSAPI(ctx context.Context, region string) (*AWSAPI, error) {
	// SDK 의 내장 retry(표준 3회)를 끈다. 호출률 제한은 HTTP 호출마다 걸려야 하고(1차), 실패 뒤 대기는 회차 단위 backoff 하나뿐이다.
	opts := []func(*awsconfig.LoadOptions) error{awsconfig.WithRetryMaxAttempts(1)}
	if region != "" {
		opts = append(opts, awsconfig.WithRegion(region))
	}
	cfg, err := awsconfig.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, err
	}
	return &AWSAPI{client: awsrds.NewFromConfig(cfg)}, nil
}

const maxRecords int32 = 100

func filter(name string, values []string) []types.Filter {
	return []types.Filter{{Name: aws.String(name), Values: values}}
}

func markerPtr(m string) *string {
	if m == "" {
		return nil
	}
	return aws.String(m)
}

func (a *AWSAPI) DescribeDBClusters(ctx context.Context, ids []string, marker string) ([]observation.Cluster, string, error) {
	out, err := a.client.DescribeDBClusters(ctx, &awsrds.DescribeDBClustersInput{
		Filters: filter("db-cluster-id", ids), MaxRecords: aws.Int32(maxRecords), Marker: markerPtr(marker),
	})
	if err != nil {
		return nil, "", err
	}
	clusters := make([]observation.Cluster, 0, len(out.DBClusters))
	for _, c := range out.DBClusters {
		oc := observation.Cluster{
			ARN: aws.ToString(c.DBClusterArn), Identifier: aws.ToString(c.DBClusterIdentifier), Status: aws.ToString(c.Status),
			Endpoint: aws.ToString(c.Endpoint), ReaderEndpoint: aws.ToString(c.ReaderEndpoint), Port: int(aws.ToInt32(c.Port)),
		}
		for _, m := range c.DBClusterMembers {
			oc.Members = append(oc.Members, observation.ClusterMember{Identifier: aws.ToString(m.DBInstanceIdentifier), IsWriter: aws.ToBool(m.IsClusterWriter)})
		}
		clusters = append(clusters, oc)
	}
	return clusters, aws.ToString(out.Marker), nil
}

func (a *AWSAPI) DescribeDBInstances(ctx context.Context, clusterIDs []string, marker string) ([]observation.Instance, string, error) {
	out, err := a.client.DescribeDBInstances(ctx, &awsrds.DescribeDBInstancesInput{
		Filters: filter("db-cluster-id", clusterIDs), MaxRecords: aws.Int32(maxRecords), Marker: markerPtr(marker),
	})
	if err != nil {
		return nil, "", err
	}
	instances := make([]observation.Instance, 0, len(out.DBInstances))
	for _, in := range out.DBInstances {
		oi := observation.Instance{
			ClusterIdentifier: aws.ToString(in.DBClusterIdentifier), Identifier: aws.ToString(in.DBInstanceIdentifier),
			Status: aws.ToString(in.DBInstanceStatus), Class: aws.ToString(in.DBInstanceClass),
			AvailabilityZone: aws.ToString(in.AvailabilityZone), ResourceID: aws.ToString(in.DbiResourceId),
		}
		if in.Endpoint != nil {
			oi.Address, oi.Port = aws.ToString(in.Endpoint.Address), int(aws.ToInt32(in.Endpoint.Port))
		}
		instances = append(instances, oi)
	}
	return instances, aws.ToString(out.Marker), nil
}

func (a *AWSAPI) DescribeBlueGreenDeployments(ctx context.Context, sourceARNs []string, marker string) ([]Deployment, string, error) {
	out, err := a.client.DescribeBlueGreenDeployments(ctx, &awsrds.DescribeBlueGreenDeploymentsInput{
		Filters: filter("source", sourceARNs), MaxRecords: aws.Int32(maxRecords), Marker: markerPtr(marker),
	})
	if err != nil {
		return nil, "", err
	}
	deployments := make([]Deployment, 0, len(out.BlueGreenDeployments))
	for _, d := range out.BlueGreenDeployments {
		od := Deployment{
			Identifier: aws.ToString(d.BlueGreenDeploymentIdentifier), SourceARN: aws.ToString(d.Source), TargetARN: aws.ToString(d.Target),
			Status: observation.DeploymentStatus(aws.ToString(d.Status)), CreateTime: aws.ToTime(d.CreateTime),
		}
		for _, t := range d.Tasks {
			od.Tasks = append(od.Tasks, observation.BlueGreenTask{Name: aws.ToString(t.Name), Status: observation.TaskStatus(aws.ToString(t.Status))})
		}
		for _, r := range d.SwitchoverDetails {
			od.Relations = append(od.Relations, observation.Relation{SourceName: aws.ToString(r.SourceMember), TargetName: aws.ToString(r.TargetMember), Status: observation.RelationStatus(aws.ToString(r.Status))})
		}
		deployments = append(deployments, od)
	}
	return deployments, aws.ToString(out.Marker), nil
}
