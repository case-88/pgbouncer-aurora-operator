// §5.6 · internal/contract · Pod 계약 (D-25)
//
// Pod spec 이 Agent 에게 약속하는 값이다: annotation·ConfigMap 이름, 환경 변수, 예약 container·volume 이름, mount 경로, 파일 이름.
// apply(Pod 렌더)와 agent(Pod 안에서 읽기)가 같은 상수를 본다. 바뀌면 Contract 버전이 바뀐다.
package contract

// 1차 설계가 정한 annotation. ack 만 Manager 판단 입력이다.
const (
	AnnotationAck   = "pgbouncer-aurora.io/ack"
	AnnotationState = "pgbouncer-aurora.io/state"
	AnnotationStats = "pgbouncer-aurora.io/stats"
)

// ConfigMapName 은 역할 ConfigMap 이름이다. 1차: <cr-name>-writer, <cr-name>-reader.
func ConfigMapName(crName string, role Role) string { return crName + "-" + string(role) }

// Agent 가 Pod 에서 읽는 환경 변수. Pod 렌더가 downward API 와 고정값으로 채운다.
const (
	EnvNamespace       = "PGBA_NAMESPACE"         // metadata.namespace (downward)
	EnvPodName         = "PGBA_POD_NAME"          // metadata.name (downward)
	EnvRole            = "PGBA_ROLE"              // writer | reader
	EnvConfigMap       = "PGBA_CONFIGMAP"         // 자기 역할 ConfigMap 이름
	EnvLogFormat       = "PGBA_LOG_FORMAT"        // plain | json
	EnvSelfResumeAfter = "PGBA_SELF_RESUME_AFTER" // Go duration 문자열. PAUSE 뒤 Manager 의 RESUME 이 이 안에 오지 않으면 Agent 가 스스로 RESUME
)

// 예약 container 이름. 사용자의 sidecars·extraInitContainers 가 쓰면 병합 검증이 거부한다.
const (
	ContainerPgBouncer = "pgbouncer"
	ContainerAgent     = "agent"
	ContainerAgentInit = "agent-init"
)

// 예약 volume 이름. 사용자의 volumes 가 쓰면 병합 검증이 거부한다.
const (
	VolumeConfig        = "config"         // emptyDir. Agent 가 쓰고 PgBouncer 가 읽는다
	VolumeManagerSecret = "manager-secret" // manager Secret 투영
	VolumeUserSecret    = "user-secret"    // user Secret 투영. 없으면 optional 로 비어 있다
	VolumeSocket        = "socket"         // emptyDir. unix_socket_dir 에 mount
)

// operator 소유 mount 경로. 사용자의 volumeMounts 와 unix_socket_dir 이 겹치면 병합 검증이 거부한다.
// socket 경로는 상수가 아니다. 병합·정규화한 unix_socket_dir 이다.
const (
	ConfigDir        = "/etc/pgbouncer"
	ManagerSecretDir = "/etc/pgbouncer-secrets/manager"
	UserSecretDir    = "/etc/pgbouncer-secrets/user"
)

// ReservedPaths 는 병합 검증에 넘기는 operator 소유 경로다.
var ReservedPaths = []string{ConfigDir, ManagerSecretDir, UserSecretDir}

// ConfigDir 안의 파일.
const (
	FileINI      = ConfigDir + "/pgbouncer.ini"
	FileUserlist = ConfigDir + "/userlist.txt"
	// FileMarker 는 init container 가 남기는 렌더 marker 다. Contract 와 렌더 generation 을 함께 기록한다.
	FileMarker = ConfigDir + "/render-marker.json"
)

// manager Secret 의 평평한 key. Manager 는 API 로, Agent 는 ManagerSecretDir/<key> 파일로 읽는다.
const (
	SecretKeyAdminUsername = "admin_username"
	SecretKeyAdminPassword = "admin_password"
	SecretKeyStatsUsername = "stats_username"
	SecretKeyStatsPassword = "stats_password"
)

// user Secret 의 key. UserSecretDir/userlist.txt 로 투영된다.
const SecretKeyUserlist = "userlist.txt"

// AgentServiceAccount 는 PgBouncer Pod 의 serviceAccountName 이다. operator 는 serviceaccounts 권한이 없어 만들지 않는다.
// 설치 manifest 가 CR namespace 마다 만든다(§5.15).
const AgentServiceAccount = "pgbouncer-aurora-agent"
