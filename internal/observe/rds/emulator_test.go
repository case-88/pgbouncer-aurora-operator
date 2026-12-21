//go:build emulator

// 이 파일은 AWS Emulator(https://github.com/aws/aws-emulator)를 상대로 RDS 어댑터와 Worker 한 회차를 돌린다.
// 실행: AWS_ENDPOINT_URL·AWS_CA_BUNDLE·AWS_REGION·자격 증명을 emulator 로 맞춘 뒤 `go test -tags emulator ./internal/observe/rds`.
// emulator 의 RDS 는 control plane 만 흉내 낸다. Aurora 전용 SQL 함수와 실제 DNS 는 없으므로 여기서는 API 응답의
// 해석(어댑터 매핑, 회차 조립, failover·switchover 뒤 모습)만 본다.
package rds

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	awsrds "github.com/aws/aws-sdk-go-v2/service/rds"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

func emulatorClient(t *testing.T) *awsrds.Client {
	t.Helper()
	// 이 테스트는 cluster·Blue/Green 배포를 만든다. 실제 AWS 로 나가면 과금 자원이 생기므로 로컬 endpoint 만 받는다.
	u, err := url.Parse(os.Getenv("AWS_ENDPOINT_URL"))
	if err != nil || (u.Hostname() != "127.0.0.1" && u.Hostname() != "localhost") {
		t.Skip("AWS_ENDPOINT_URL must point at a local AWS Emulator (127.0.0.1 or localhost); run make emulator-up test-emulator")
	}
	cfg, err := config.LoadDefaultConfig(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return awsrds.NewFromConfig(cfg)
}

// waitFor 는 cond 가 참이 될 때까지 짧게 다시 묻는다. emulator 는 상태 전이를 짧은 지연 뒤에 끝낸다.
func waitFor(t *testing.T, what string, cond func() (bool, error)) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for {
		ok, err := cond()
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: timed out", what)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// oneRound 는 Worker 를 띄워 cr 의 회차 하나를 받아 온다.
func oneRound(t *testing.T, api API, cr observation.CRKey, reg Registration) observation.RDSRound {
	t.Helper()
	s := &sink{}
	w := New(api, s, Config{Interval: time.Hour, Timeout: 10 * time.Second, PerSecond: 50}, observation.RealClock{})
	w.Register(cr, reg)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { w.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	var r observation.RDSRound
	waitFor(t, "rds round", func() (bool, error) {
		var n int
		r, n = s.last(cr)
		return n > 0, nil
	})
	if r.Outcome != observation.RDSSuccess {
		t.Fatalf("round outcome = %s err=%q", r.Outcome, r.Err)
	}
	return r
}

func writerOf(c *observation.Cluster) string {
	for _, m := range c.Members {
		if m.IsWriter {
			return m.Identifier
		}
	}
	return ""
}

func TestEmulatorRDSRounds(t *testing.T) {
	client := emulatorClient(t)
	api, err := NewAWSAPI(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	name := fmt.Sprintf("orders-%d", time.Now().UnixNano()%1_000_000)
	cr := observation.CRKey{Namespace: "db", Name: name}

	if _, err := client.CreateDBCluster(ctx, &awsrds.CreateDBClusterInput{DBClusterIdentifier: aws.String(name),
		Engine: aws.String("aurora-postgresql"), MasterUsername: aws.String("app"), MasterUserPassword: aws.String("Passw0rd123")}); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 2; i++ {
		if _, err := client.CreateDBInstance(ctx, &awsrds.CreateDBInstanceInput{DBInstanceIdentifier: aws.String(fmt.Sprintf("%s-%d", name, i)),
			DBClusterIdentifier: aws.String(name), Engine: aws.String("aurora-postgresql"), DBInstanceClass: aws.String("db.r6g.large")}); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "cluster available", func() (bool, error) {
		out, err := client.DescribeDBClusters(ctx, &awsrds.DescribeDBClustersInput{DBClusterIdentifier: aws.String(name)})
		if err != nil {
			return false, err
		}
		return aws.ToString(out.DBClusters[0].Status) == "available" && len(out.DBClusters[0].DBClusterMembers) == 2, nil
	})

	// 1 평상시: cluster·instance·"배포 없음" 이 한 회차에 담긴다.
	r := oneRound(t, api, cr, Registration{Cluster: name, BlueGreenEnabled: true})
	if r.Cluster == nil || r.Cluster.Identifier != name || len(r.Cluster.Members) != 2 || writerOf(r.Cluster) != name+"-1" {
		t.Fatalf("normal round cluster = %+v", r.Cluster)
	}
	if len(r.Instances) != 2 || !r.BlueGreen.Checked || r.BlueGreen.Exists {
		t.Fatalf("normal round instances=%d bluegreen=%+v", len(r.Instances), r.BlueGreen)
	}
	t.Logf("normal: writer=%s endpoint=%q port=%d", writerOf(r.Cluster), r.Cluster.Endpoint, r.Cluster.Port)

	// 2 failover: writer 가 바뀐 그림이 다음 회차에 담긴다.
	if _, err := client.FailoverDBCluster(ctx, &awsrds.FailoverDBClusterInput{DBClusterIdentifier: aws.String(name),
		TargetDBInstanceIdentifier: aws.String(name + "-2")}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "failover completed", func() (bool, error) {
		out, err := client.DescribeDBClusters(ctx, &awsrds.DescribeDBClustersInput{DBClusterIdentifier: aws.String(name)})
		if err != nil {
			return false, err
		}
		for _, m := range out.DBClusters[0].DBClusterMembers {
			if aws.ToBool(m.IsClusterWriter) {
				return aws.ToString(m.DBInstanceIdentifier) == name+"-2", nil
			}
		}
		return false, nil
	})
	r = oneRound(t, api, cr, Registration{Cluster: name, BlueGreenEnabled: true})
	if writerOf(r.Cluster) != name+"-2" {
		t.Fatalf("after failover writer = %q", writerOf(r.Cluster))
	}

	// 3 Blue/Green 배포: target cluster·instance·관계가 회차에 담긴다.
	src := r.Cluster.ARN
	bg, err := client.CreateBlueGreenDeployment(ctx, &awsrds.CreateBlueGreenDeploymentInput{
		BlueGreenDeploymentName: aws.String(name + "-bg"), Source: aws.String(src)})
	if err != nil {
		t.Fatal(err)
	}
	id := aws.ToString(bg.BlueGreenDeployment.BlueGreenDeploymentIdentifier)
	waitFor(t, "deployment available", func() (bool, error) {
		out, err := client.DescribeBlueGreenDeployments(ctx, &awsrds.DescribeBlueGreenDeploymentsInput{BlueGreenDeploymentIdentifier: aws.String(id)})
		if err != nil {
			return false, err
		}
		return aws.ToString(out.BlueGreenDeployments[0].Status) == "AVAILABLE", nil
	})
	r = oneRound(t, api, cr, Registration{Cluster: name, BlueGreenEnabled: true})
	b := r.BlueGreen
	if !b.Exists || b.DeploymentIdentifier != id || b.Status != observation.DeploymentAvailable || b.TargetClusterIdentifier == "" {
		t.Fatalf("prepared round bluegreen = %+v", b)
	}
	// emulator 의 SwitchoverDetails 는 cluster 행만 주고 green instance 도 만들지 않는다(실제 AWS 는 instance 행을 준다).
	// 그래서 여기서 Relations·TargetInstances 는 비어 있을 수 있다. 어댑터를 emulator 에 맞추지 않는다.
	t.Logf("prepared: target=%s instances=%d relations=%d partial=%v writer=%q port=%d",
		b.TargetClusterIdentifier, len(b.TargetInstances), len(b.Relations), b.Partial, b.TargetWriterEndpoint, b.TargetPort)

	// 4 switchover: 같은 이름(CR 의 clusterName)으로 다시 물으면 무엇이 보이는가. D-107 의 전제를 기록한다.
	if _, err := client.SwitchoverBlueGreenDeployment(ctx, &awsrds.SwitchoverBlueGreenDeploymentInput{BlueGreenDeploymentIdentifier: aws.String(id)}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "switchover completed", func() (bool, error) {
		out, err := client.DescribeBlueGreenDeployments(ctx, &awsrds.DescribeBlueGreenDeploymentsInput{BlueGreenDeploymentIdentifier: aws.String(id)})
		if err != nil {
			return false, err
		}
		return aws.ToString(out.BlueGreenDeployments[0].Status) == "SWITCHOVER_COMPLETED", nil
	})
	r = oneRound(t, api, cr, Registration{Cluster: name, BlueGreenEnabled: true})
	if r.Cluster == nil || r.Cluster.Identifier != name {
		t.Fatalf("the production name must still resolve to a cluster: %+v", r.Cluster)
	}
	t.Logf("after switchover: cluster=%s arn=%s writer=%s members=%d bluegreen exists=%v id=%q status=%s",
		r.Cluster.Identifier, r.Cluster.ARN, writerOf(r.Cluster), len(r.Cluster.Members), r.BlueGreen.Exists, r.BlueGreen.DeploymentIdentifier, r.BlueGreen.Status)
}
