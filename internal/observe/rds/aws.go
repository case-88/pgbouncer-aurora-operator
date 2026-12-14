package rds

import (
	"context"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	awsrds "github.com/aws/aws-sdk-go-v2/service/rds"
	"github.com/aws/aws-sdk-go-v2/service/rds/types"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// 필터 이름과 페이지 크기는 이 파일에만 둔다. 회차 논리는 SDK 의 문자열을 모른다.
const (
	filterClusterID = "db-cluster-id" // identifier 와 ARN 을 모두 받는다
	filterSource    = "source"
	maxRecords      = int32(100)
)

// AWSAPI 는 aws-sdk-go-v2 어댑터다. SDK 타입은 이 파일 밖으로 나가지 않는다.
type AWSAPI struct {
	client *awsrds.Client
}

// NewAWSAPI 는 기본 자격 사슬(IRSA·환경 변수·profile)로 client 를 만든다. region 이 비면 SDK 기본값이다.
// SDK 내부 재시도를 끄므로 페이지 한 호출이 실제 HTTP 한 시도다 — 호출률과 재시도는 Worker 가 정한다.
func NewAWSAPI(ctx context.Context, region string) (*AWSAPI, error) {
	opts := []func(*config.LoadOptions) error{config.WithRetryMaxAttempts(1)}
	if region != "" {
		opts = append(opts, config.WithRegion(region))
	}
	cfg, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, err
	}
	return &AWSAPI{client: awsrds.NewFromConfig(cfg)}, nil
}

func marker(m string) *string {
	if m == "" {
		return nil
	}
	return aws.String(m)
}

func filter(name string, values []string) []types.Filter {
	return []types.Filter{{Name: aws.String(name), Values: values}}
}

func (a *AWSAPI) DescribeDBClusters(ctx context.Context, ids []string, mk string) ([]observation.Cluster, string, error) {
	out, err := a.client.DescribeDBClusters(ctx, &awsrds.DescribeDBClustersInput{
		Filters: filter(filterClusterID, ids), Marker: marker(mk), MaxRecords: aws.Int32(maxRecords)})
	if err != nil {
		return nil, "", err
	}
	cs := make([]observation.Cluster, 0, len(out.DBClusters))
	for _, c := range out.DBClusters {
		oc := observation.Cluster{
			ARN: aws.ToString(c.DBClusterArn), Identifier: aws.ToString(c.DBClusterIdentifier),
			Status: aws.ToString(c.Status), Endpoint: aws.ToString(c.Endpoint), ReaderEndpoint: aws.ToString(c.ReaderEndpoint),
			Port: int(aws.ToInt32(c.Port)),
		}
		for _, m := range c.DBClusterMembers {
			oc.Members = append(oc.Members, observation.ClusterMember{Identifier: aws.ToString(m.DBInstanceIdentifier), IsWriter: aws.ToBool(m.IsClusterWriter)})
		}
		cs = append(cs, oc)
	}
	return cs, aws.ToString(out.Marker), nil
}

func (a *AWSAPI) DescribeDBInstances(ctx context.Context, clusterIDs []string, mk string) ([]observation.Instance, string, error) {
	out, err := a.client.DescribeDBInstances(ctx, &awsrds.DescribeDBInstancesInput{
		Filters: filter(filterClusterID, clusterIDs), Marker: marker(mk), MaxRecords: aws.Int32(maxRecords)})
	if err != nil {
		return nil, "", err
	}
	is := make([]observation.Instance, 0, len(out.DBInstances))
	for _, in := range out.DBInstances {
		oi := observation.Instance{
			ClusterIdentifier: aws.ToString(in.DBClusterIdentifier), Identifier: aws.ToString(in.DBInstanceIdentifier),
			Status: aws.ToString(in.DBInstanceStatus), Class: aws.ToString(in.DBInstanceClass),
			AvailabilityZone: aws.ToString(in.AvailabilityZone), ResourceID: aws.ToString(in.DbiResourceId),
		}
		if in.Endpoint != nil {
			oi.Address, oi.Port = aws.ToString(in.Endpoint.Address), int(aws.ToInt32(in.Endpoint.Port))
		}
		is = append(is, oi)
	}
	return is, aws.ToString(out.Marker), nil
}

func (a *AWSAPI) DescribeBlueGreenDeployments(ctx context.Context, sources []string, mk string) ([]Deployment, string, error) {
	out, err := a.client.DescribeBlueGreenDeployments(ctx, &awsrds.DescribeBlueGreenDeploymentsInput{
		Filters: filter(filterSource, sources), Marker: marker(mk), MaxRecords: aws.Int32(maxRecords)})
	if err != nil {
		return nil, "", err
	}
	ds := make([]Deployment, 0, len(out.BlueGreenDeployments))
	for _, b := range out.BlueGreenDeployments {
		d := Deployment{
			Identifier: aws.ToString(b.BlueGreenDeploymentIdentifier),
			SourceARN:  aws.ToString(b.Source), TargetARN: aws.ToString(b.Target),
			Status:     observation.DeploymentStatus(aws.ToString(b.Status)),
			CreateTime: aws.ToTime(b.CreateTime),
		}
		for _, t := range b.Tasks {
			d.Tasks = append(d.Tasks, observation.BlueGreenTask{Name: aws.ToString(t.Name), Status: observation.TaskStatus(aws.ToString(t.Status))})
		}
		for _, s := range b.SwitchoverDetails {
			// SwitchoverDetails 에는 cluster:·cluster-endpoint:·db: 멤버가 섞여 온다. instance 관계만 target instance
			// 목록과 견줄 수 있으므로 db: 멤버만 옮긴다. 나머지를 섞으면 Partial 이 언제나 참이 된다.
			if !isInstanceARN(aws.ToString(s.SourceMember)) || !isInstanceARN(aws.ToString(s.TargetMember)) {
				continue
			}
			d.Relations = append(d.Relations, observation.Relation{
				SourceName: instanceName(aws.ToString(s.SourceMember)), TargetName: instanceName(aws.ToString(s.TargetMember)),
				Status: observation.RelationStatus(aws.ToString(s.Status)),
			})
		}
		ds = append(ds, d)
	}
	return ds, aws.ToString(out.Marker), nil
}

// isInstanceARN 은 RDS DB instance ARN(arn:<partition>:rds:<region>:<account>:db:<name>)인지다.
func isInstanceARN(arn string) bool {
	parts := strings.Split(arn, ":")
	return len(parts) == 7 && parts[2] == "rds" && parts[5] == "db"
}

// instanceName 은 SwitchoverDetails 의 멤버 ARN(arn:…:db:<name>)에서 instance 이름을 꺼낸다.
// target instance 목록과 이름으로 비교한다.
func instanceName(arn string) string {
	return arn[strings.LastIndexByte(arn, ':')+1:]
}
