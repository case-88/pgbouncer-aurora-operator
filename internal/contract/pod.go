// §5.6 · Pod 계약 상수. apply 와 agent 가 글자 하나까지 같게 써야 하는 값이다

package contract

// annotation 셋. ack 만 판단 입력이고 state·stats 는 표시 전용 원문이다.
const (
	AnnotationAck   = "pgbouncer-aurora.io/ack"
	AnnotationState = "pgbouncer-aurora.io/state"
	AnnotationStats = "pgbouncer-aurora.io/stats"
)

// 환경 변수. 이름은 apply 가 넣고 agent 가 읽는다.
const (
	EnvNamespace       = "PGBA_NAMESPACE"
	EnvPodName         = "PGBA_POD_NAME"
	EnvGroup           = "PGBA_GROUP"
	EnvRole            = "PGBA_ROLE"
	EnvConfigMap       = "PGBA_CONFIGMAP"
	EnvLogFormat       = "PGBA_LOG_FORMAT"
	EnvSelfResumeAfter = "PGBA_SELF_RESUME_AFTER"
)

// 예약 container 이름.
const (
	ContainerPgBouncer = "pgbouncer"
	ContainerAgent     = "agent"
	ContainerAgentInit = "agent-init"
)

// 예약 volume 이름.
const (
	VolumeConfig        = "config"
	VolumeManagerSecret = "manager-secret"
	VolumeUserSecret    = "user-secret"
	VolumeSocket        = "socket"
)

// Agent 가 읽고 쓰는 고정 경로.
const (
	ConfigDir        = "/etc/pgbouncer"
	ManagerSecretDir = "/etc/pgbouncer-secrets/manager"
	UserSecretDir    = "/etc/pgbouncer-secrets/user"

	FileINI      = ConfigDir + "/pgbouncer.ini"
	FileUserlist = ConfigDir + "/userlist.txt"
	FileMarker   = ConfigDir + "/render-marker.json"
)

// Manager만 Aurora 관측에 쓴다. Agent에 마운트하지 않는다.
const (
	SecretKeyDiscoveryUsername = "discovery_username"
	SecretKeyDiscoveryPassword = "discovery_password"
)

// manager Secret 중 Agent가 PgBouncer 콘솔에 쓰는 네 키.
const (
	SecretKeyAdminUsername = "admin_username"
	SecretKeyAdminPassword = "admin_password"
	SecretKeyStatsUsername = "stats_username"
	SecretKeyStatsPassword = "stats_password"
)

// user Secret 의 key.
const SecretKeyUserlist = "userlist.txt"

// AgentServiceAccount 는 Agent Pod 가 쓰는 ServiceAccount 이름이다.
const AgentServiceAccount = "pgbouncer-aurora-agent"

// ConfigMapName 은 그룹 ConfigMap 이름이다. group 은 g.String() 이 만든 문자열이다.
func ConfigMapName(crName, group string) string {
	return crName + "-" + group
}

// ReservedPaths 는 operator 가 Pod 안에서 소유하는 경로 목록이다.
// pgbouncer.Validate 와 apply 의 volumeMount 검사가 같은 값을 받는다.
var ReservedPaths = []string{ConfigDir, ManagerSecretDir, UserSecretDir}
