# kafka-log-consumer-lag-and-loss

Kafka 로 실시간 로그를 소비할 때 컨슈머 랙이 서버 메모리로 옮겨 가는 과정, 파티션 분할 · 버퍼 상한의 효과, acks · 커밋 순서별 유실 · 중복, 소비 중 Elasticsearch 장애를 로컬에서 재현해 측정한 실험입니다.

## 요약

1절의 가설 · 판정 기준은 첫 측정보다 먼저 커밋했습니다. 결과와 판정은 측정 뒤에 채웁니다.

| 질문 | 결과 | 사전 기준 대비 |
|---|---|---|
| Q1 실시간 로그 적체 → 메모리 | (측정 뒤 기록) | (측정 뒤 기록) |
| Q2a 프로듀서 acks 별 유실 · 중복 | (측정 뒤 기록) | (측정 뒤 기록) |
| Q2b 컨슈머 커밋 위치별 유실 · 중복 | (측정 뒤 기록) | (측정 뒤 기록) |
| Q3 ES 정지 중 Connect ES 싱크 | (측정 뒤 기록) | (측정 뒤 기록) |

## 1. 목적

**실시간 로그 조회 서비스와 같은 구조(로그 토픽 하나를 한 컨슈머가 소비하고, 화면으로 내보내는 버퍼를 거치는 구조)에서 소비가 밀리면 어느 구간에서 메모리가 오르는지, acks · 커밋 순서 · ES 장애가 유실 · 중복을 어떻게 바꾸는지 재현으로 판정합니다.**

이 실험은 「이 구조라면 어느 구간에서 메모리가 오르는가」를 보입니다. 당시 운영에서 무엇이 원인이었는지는 확정하지 않습니다.

| 질문 | 판정에 쓰는 비교 | 우선순위 |
|---|---|---|
| Q1 파티션 하나를 한 컨슈머가 소비할 때, 긴 작업에 막혀 생긴 로그 적체가 서버 메모리로 언제 · 얼마나 옮겨 가는가. 파티션을 종류별로 나누거나 내보내는 버퍼에 상한을 두면 어떻게 달라지는가 | A · B · B' · C · 기준 | 1 |
| Q2a 리더 브로커를 SIGKILL 했을 때 acks 0 · 1 · all 에서 확인받고도 잃은 건수와 중복 건수는 | P0 · P1 · P2 · P3 | 2 |
| Q2b 컨슈머를 SIGKILL 했을 때 커밋 위치(처리 앞 · 처리 뒤 · 멱등 소비)에 따라 유실 · 중복은 | K0 · K1 · K2 | 3 |
| Q3 ES 가 60초 멈출 때 Connect ES 싱크의 재시도 예산에 따라 유실 · 중복 · 복구 방식은 | E0 · E1 | 4 |

시간이 모자라면 Q3 → P3 · 대가 확인 → B' 순서로 자르고, 자른 것은 5절에 적습니다.

### 1.1 비교군

**Q1** (토픽 하나에 이벤트 세 종류 BUILD · APPLOG · LOADING)

| 기호 | 파티션 | 리스너 스레드 | 출력 버퍼 |
|---|---|---|---|
| A (대조군, 당시 구성) | 1 | 1 | 상한 없음 |
| B | 종류별 3 | 3 (concurrency 3) | 상한 없음 |
| B' | 종류별 3 | 1 | 상한 없음 |
| C | 1 | 1 | 상한 10,000건, 넘치면 오래된 것부터 버림 |
| 기준 | A 와 같음 | A 와 같음 | BUILD 없음 (하네스 자체가 메모리를 키우지 않는지 확인) |

**Q2a** (컨트롤러 1 · 브로커 3, RF 3, 파티션 3, min.insync.replicas 2, unclean 리더 선출 끔. 프로듀서 값은 전부 명시 설정)

| 기호 | acks | enable.idempotence |
|---|---|---|
| P0 (대조군, 당시 구성) | 0 | false |
| P1 | 1 | false |
| P2 | all | true |
| P3 | all | false |

**Q2b** (브로커 1, 파티션 1, Spring Kafka ack-mode RECORD)

| 기호 | 처리 방식 |
|---|---|
| K0 (대조군, 당시 구성) | 리스너가 비동기 실행기에 넘기고 바로 반환한다. 커밋이 처리보다 앞선다 |
| K1 | 리스너 안에서 동기 처리한 뒤 반환한다 |
| K2 | K1 + 처리 ID 를 고유키로 두고 이미 처리한 ID 는 건너뛴다 |

**Q3** (브로커 1, Connect ES 싱크 1태스크, ES 단일 노드. 문서 ID 는 토픽 + 파티션 + 오프셋)

| 기호 | 재시도 예산 |
|---|---|
| E0 | 커넥터 기본값 (max.retries 5, retry.backoff.ms 100) |
| E1 | 정지 시간(60초)보다 긴 예산 (max.retries 12, retry.backoff.ms 100. 지수 백오프 합이 수백 초) |

Q3 에는 대조군이 없습니다. 당시 커넥터 설정 기록이 없기 때문입니다.

### 1.2 당시 구성 기록에서 옮긴 값

| # | 값 | 실험에서 |
|---|---|---|
| F1 | 로그 수집기(Fluentd forwarder, DaemonSet)가 로그 토픽에 required_acks 0 으로 발행했다 | Q2a P0. 프로듀서는 Java 클라이언트로 바꿔 잰다 |
| F2 | 컨슈머 그룹 1 · 파티션 1, 프로세스 하나가 모든 이벤트를 처리했다 | Q1 A |
| F3 | 분 단위 빌드 요청이 도는 동안 로그 이벤트가 밀렸다. 동기 처리 시 소비가 수십 초\~1분 막혔고 빌드는 수 분 걸렸다 | BUILD 블록 30 · 60 · 120초 |
| F4 | 근본 수정은 빌드 · 앱 로그 · 로딩 세 종류로 파티션을 나눈 것이다 | Q1 B |
| F5 | 로그 이벤트가 200만 개 수준으로 밀렸다 | 재지 않고 계산으로만 |
| F6 | 실시간 조회는 로그 토픽을 직접 구독하고, 과거분은 ES 를 1회 조회했다 | Q1 출력 경로 |
| F7 | 메모리는 내보내는 쪽에 쌓였다고 추정했다(코드 기록 없음) | Q1 이 시험하는 가설 |
| F8 | ack-mode RECORD, 비동기 처리로 바꾼 뒤 오프셋이 처리보다 먼저 커밋됐다 | Q2b K0 |
| F12 | ES 적재는 Kafka Connect ES 싱크였고, 실시간 조회와 다른 컨슈머 그룹이었다 | Q3 |

옮기지 못한 값: Kafka · Spring Kafka · ES 버전, 메시지 크기 · 발행 속도, max.poll.records · fetch 설정, 출력 전송 방식과 버퍼 구조, JVM 힙 · 노드 메모리, 사건 당시 파티션 수, 커넥터 설정, ES refresh, Fluentd 버퍼. 이벤트 암호화는 넣지 않았습니다. 프로듀서는 Fluentd 가 아니라 Java 클라이언트입니다.

### 1.3 가설의 근거로 확인한 엔진 동작 (측정 전 원전 확인)

| 동작 | 원전의 내용 | 출처 |
|---|---|---|
| 클라이언트 3.0 이후 acks · 멱등 기본값 | 프로듀서 `acks` 기본값은 `all`, `enable.idempotence` 기본값은 `true` 이고 "Idempotence is enabled by default if no conflicting configurations are set". 3.0.0 · 3.1.0 은 버그(KAFKA-13598)로 기본값이 적용되지 않았고 3.0.1 · 3.1.1 · 3.2.0 에서 고쳐졌다. Connect 는 자기 프로듀서의 멱등을 기본으로 끈다 | [Kafka 3.9 Producer Configs](https://kafka.apache.org/39/documentation.html#producerconfigs), [Kafka 3.9 Upgrade 노트 「Notable changes in 3.2.0 / 3.1.1」](https://kafka.apache.org/39/documentation.html#upgrade) |
| acks 1 이 확인받고도 잃는 구간 | "acks=1 ... the leader will write the record to its local log but will respond without awaiting full acknowledgement from all followers. In this case should the leader fail immediately after acknowledging the record but before the followers have replicated it then the record will be lost." acks 0 은 "retries configuration will not take effect", 돌려받는 오프셋은 항상 -1 | [Kafka 3.9 Producer Configs `acks`](https://kafka.apache.org/39/documentation.html#producerconfigs) |
| Connect DLQ 적용 범위 | 기본은 "fail fast"(`errors.tolerance=none`, `errors.retry.timeout=0`). DLQ 는 "converter, transforms, or within the sink connector itself" 의 오류를 받되, 커넥터 안의 오류는 커넥터가 `ErrantRecordReporter` 로 보고해야 들어간다. ES 싱크는 요청 전체의 실패(연결 오류 · 타임아웃 · 요청 전체 HTTP 오류)를 `max.retries` 로 재시도하고 소진하면 태스크를 실패시킨다. DLQ 로 가는 것은 문서 단위 거부(매핑 · 파싱 오류 등)다 | [Kafka 3.9 Connect 「Error Reporting in Connect」 · 「Errant Record Reporter」](https://kafka.apache.org/39/documentation.html#connect_errorreporting), [Confluent ES 싱크 개요 「Automatic retries」 · 「Dead Letter Queue」](https://docs.confluent.io/kafka-connectors/elasticsearch/current/overview.html) |
| ES 싱크 문서 ID 설정 | `key.ignore=true` 면 문서 ID 는 "topic+partition+offset". 커넥터는 at least once 로 전달하고, 다시 전달된 레코드는 같은 ID 로 덮여 중복 문서가 생기지 않는다(`use.autogenerated.ids=true` 면 중복 생김). `max.retries` 기본 5, `retry.backoff.ms` 기본 100(시도 n 전에 100 × 2^n ms 에 지터), `read.timeout.ms` 기본 3000, `flush.timeout.ms` 기본 180000, `max.buffered.records` 기본 20000 | [Confluent ES 싱크 설정](https://docs.confluent.io/kafka-connectors/elasticsearch/current/configuration_options.html), [개요 「Delivery guarantees」](https://docs.confluent.io/kafka-connectors/elasticsearch/current/overview.html) |

Confluent 문서는 확인 시점(2026-12-05)의 최신판입니다. 실험에 설치한 커넥터 버전은 2절에 적습니다.

### 1.4 가설 · 반증 조건 · 판정 기준 (실행 전에 정함)

**Q1** (30초 워밍업 뒤 BUILD 하나. A 는 블록 30 · 60 · 120초 = 적체 3만 · 6만 · 12만, B · B' · C 는 120초)

체크포인트 라이브 힙은 `System.gc()` 직후 사용 힙입니다. c0 블록 직전, c1 블록 끝, c2 블록 뒤 APPLOG 랙이 0 이 된 순간(버퍼 피크), c3 버퍼가 빈 순간. 손실과 이어지는 값은 c2 − c0 입니다.

| 비교군 | 가설 | 반증 조건 |
|---|---|---|
| A 블록 중 | 랙 ≈ 발행 속도 × 블록 시간(±10%), 힙 c1 − c0 ≤ 10MB. 적체는 브로커에 있고 컨슈머 메모리로 오지 않는다 | c1 − c0 > 10MB |
| A 따라잡기 | c2 − c0 는 적체 건수에 선형이고 메시지당 512B\~1.5KB | 세 수준 회귀 R² < 0.95 또는 메시지당 < 512B |
| B | 블록 중 APPLOG 랙 ≤ 1,000, c2 − c0 ≤ 10MB | APPLOG 랙 > 10,000 |
| B' | 랙이 A 와 같다(±10%). 파티션을 나눠도 스레드가 하나면 막힌다 | B' 랙이 A 의 50% 미만 |
| C | 랙은 A 와 같고 c2 − c0 ≤ 1만 × 메시지당 값 + 10MB, 버린 건수 ≈ 적체 − 1만(±10%) | 힙 증가가 예측의 2배 초과 또는 버린 건수 0 |
| 기준 | 버퍼 피크 ≤ 1,000, 힙 변화 ≤ 10MB | 넘으면 하네스부터 고친다 |

200만 건은 재지 않고 「200만 × 메시지당 힙」 계산으로만 말합니다. OOM 이 어디서 나는지는 말하지 않습니다. 회차는 칸마다 2회, 두 회차의 c2 − c0 차이가 10% 를 넘으면 3회째를 돌립니다(A 6 · B · B' · C 각 2 · 기준 2 = 14회).

**Q2a** (고유 일련번호 키로 초당 5,000건 60초, t=20s 파티션 0 리더 SIGKILL, t=40s 재기동. 토픽 전체를 처음부터 읽는 독립 검증기로 셈)

| 비교군 | 가설 | 반증 조건 |
|---|---|---|
| P0 | 보낸 시도 대비 없는 것이 5회 중 4회 이상 1건 이상 | 유실 회차 ≤ 2 |
| P1 | 확인받고도 잃은 것(acked-lost)이 5회 중 1회 이상 | 0/5 면 「이 환경에서 관찰 안 됨」으로 적는다 |
| P2 | acked-lost 0 · 중복 0 (5/5) | 한 회차라도 1건 이상 |
| P3 | 중복이 5회 중 1회 이상 | 0/5 면 「관찰 안 됨」으로 적는다 |

대가 확인 1회: P2 에서 브로커 둘을 내리면 쓰기가 거부되는지(재시도 없는 탐침 프로듀서의 오류 종류와 확인 수 정체로 봄).

**Q2b** (3,000건, 처리 1건당 200ms(쓰기 포함), 소비 시작 30초 뒤 컨슈머 SIGKILL, 재기동 뒤 끝까지. 회차 3회씩 9회)

| 비교군 | 가설 | 반증 조건 |
|---|---|---|
| K0 | 유실 = 종료 시점 실행기 큐 + 처리 중 건수(> 0), 중복 0 | 3회 모두 유실 0 |
| K1 | 유실 0, 중복 0 또는 1 | 유실 ≥ 1 또는 중복 ≥ 2 |
| K2 | 유실 0, 실효 중복 0 | 실효 중복 ≥ 1 |

**Q3** (초당 500건 고유 키 150초, t=30s ES 정지, 60초 뒤 재개. 회차 3회씩 6회)

| 비교군 | 가설 | 반증 조건 |
|---|---|---|
| E0 | 정지 30초 안에 태스크 FAILED, ES 복구 뒤 5분 동안 스스로 돌아오지 않음, 수동 재시작 뒤 유실 0 · 중복 0 | 스스로 복구 · 유실 ≥ 1 · 중복 ≥ 1 |
| E1 | 살아남아 자동으로 따라잡음, 유실 0 · 중복 0 | FAILED · 유실 ≥ 1 · 중복 ≥ 1 |

지표는 유실 · 중복(ES 문서의 키 대 보낸 고유 키), 랙 피크, 랙 해소 시간이고 랙 해소 시간은 E0 · E1 사이의 상대 비교로만 씁니다.

### 1.5 실행 세부 (설계가 정하지 않은 값, 실행 전에 정함)

| 무엇 | 값 | 이유 |
|---|---|---|
| Q1 페이로드 · LOADING 발행 | APPLOG 512B 문자열(가정값, 기록 없음), LOADING 초당 10건 · 핸들러는 건수만 셈 | 설계는 LOADING 속도를 정하지 않았다. APPLOG 판정에 영향이 없도록 작게 둔다 |
| Q1 APPLOG 랙 | APPLOG 가 든 파티션의 끝 오프셋 − 처리한 오프셋(A · C 는 파티션 하나라 LOADING · BUILD 가 약 1% 섞임) | 브로커 기준 값이고 ±10% 판정에 비해 섞임이 작다 |
| Q1 「랙이 0 이 된 순간」 | 블록이 끝난 뒤 랙 ≤ 200(발행 0.2초분)이 처음 관측된 순간, 100ms 간격 확인 | 발행이 계속되므로 랙이 정확히 0 에 머물지 않는다 |
| Q1 「버퍼가 빈 순간」 | c2 뒤 버퍼 길이 ≤ 50 | 같은 이유 |
| Q1 기준 회차 | BUILD 대신 표시 이벤트를 받아 c0, 60초 뒤 c1, 이어 c2 · c3 | 같은 구간의 힙 변화를 비교한다 |
| Q1 출력 버퍼 | `LinkedBlockingDeque` 에 레코드 사본(키 · 값 문자열 · 파티션 · 오프셋 · 시각) | 메시지당 값에 버퍼 노드 비용이 들어간다 |
| Q1 JVM | 호스트 JDK 17, `-Xmx2g`, G1 | 측정 모드(라이브셋)만 잰다 |
| Q2a 값 크기 · 키 | 값 100B, 키 8자리 일련번호 | 유실 · 중복 판정에 크기가 쓰이지 않는다 |
| Q2a 검증 시점 | 프로듀서 종료(close 최대 120초) 뒤 모든 파티션 ISR 이 3 으로 돌아온 다음 | 따라잡기 전에 읽으면 유실로 잘못 센다 |
| Q2b 「쓰기」 | 200ms 처리 끝에 처리 기록 파일에 한 줄 추가(flush) | 프로세스 SIGKILL 에도 OS 에 넘어간 줄은 남는다 |
| Q2b 실행 | 같은 회차 번호의 K0 · K1 · K2 를 서로 다른 토픽 · 그룹으로 동시에 돌린다 | K1 · K2 는 회차당 약 10분이다. 공유 상태가 없고 판정 값에 시간 지표가 없다 |
| Q3 「ES 가 멈춤」 | `docker pause` 60초 뒤 `docker unpause` | 프로세스가 멈춘 상태(연결은 받되 응답 없음)를 정확히 60초 만든다 |
| Q3 E0 수동 재시작 | ES 재개 5분 뒤 태스크 재시작 REST 호출 | 가설의 「5분 동안 스스로 돌아오지 않음」을 본 뒤 |

## 2. 구성

(측정 전 갱신)

## 3. 결과

(측정 뒤 기록)

## 4. 결론 · 한계

(측정 뒤 기록)

## 5. 설계에서 바뀐 것 · 잘라낸 것

(측정 뒤 기록)
