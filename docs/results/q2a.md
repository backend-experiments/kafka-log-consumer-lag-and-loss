# Q2a 결과: 리더 브로커 SIGKILL 때 acks 별 유실 · 중복

회차별 원자료는 [q2a/runs](q2a/runs) (`result.json` · `events.csv` 신호 시각 · `per_second.csv` 초당 보낸 · 확인 · 오류 누계 · `topic-before.txt` · `topic-after.txt`), 집계는 [q2a/q2a_runs.csv](q2a/q2a_runs.csv) 입니다. 집계 명령은 `python3 scripts/analyze_q2a.py docs/results/q2a` 입니다.

회차마다 30만 건(초당 5,000건 × 60초)을 보냈고 t≈20.5초에 파티션 0 리더를 `docker kill`(SIGKILL), t≈40.5초에 `docker start` 했습니다. 검증기는 프로듀서를 닫고 모든 파티션의 ISR 이 3 으로 돌아온 뒤 토픽 전체를 처음부터 읽었습니다.

## 회차별 값

acks 0 의 「확인」은 콜백 성공(오프셋 -1)이라 브로커 확인이 아닙니다. P0 는 「보낸 시도 대비 없는 것」으로 판정합니다.

| 비교군 | 회차 | 죽인 리더 | 확인 | 오류 | 확인받고도 잃은 것 | 보낸 시도 대비 없는 것 | 중복 키 |
|---|---|---|---|---|---|---|---|
| P0 acks 0 | r1 | 1 | 300,000 | 0 | - | 0 | 0 |
| P0 acks 0 | r2 | 1 | 300,000 | 0 | - | 0 | 0 |
| P0 acks 0 | r3 | 3 | 300,000 | 0 | - | **123** | 0 |
| P0 acks 0 | r4 | 3 | 300,000 | 0 | - | 0 | 0 |
| P0 acks 0 | r5 | 2 | 300,000 | 0 | - | 0 | 0 |
| P1 acks 1 · 멱등 끔 | r1\~r5 | 2 · 1 · 3 · 1 · 2 | 각 300,000 | 0 | 0 | 0 | 0 |
| P2 acks all · 멱등 켬 | r1\~r5 | 1 · 2 · 3 · 2 · 3 | 각 300,000 | 0 | 0 | 0 | 0 |
| P3 acks all · 멱등 끔 | r1 | 1 | 300,000 | 0 | 0 | 0 | **2** (여분 레코드 2) |
| P3 acks all · 멱등 끔 | r2\~r5 | 2 · 1 · 1 · 2 | 각 300,000 | 0 | 0 | 0 | 0 |

P0 r3 의 초당 누계를 보면 리더를 죽인 t=20.5초 뒤에도 콜백 「확인」이 계속 올라갔습니다(소켓 버퍼에 넣은 것을 보낸 것으로 칩니다). P3 r1 은 t=20.5초부터 확인 수가 99,990 에 멈췄다가 재시도로 따라잡았고, 그 재시도에서 두 키가 두 번 쓰였습니다.

## 해석: P0 가 5회 중 1회만 잃은 이유

가설은 「리더가 죽을 때 acks 0 은 대부분 회차에서 잃는다」였고 틀렸습니다. 원자료와 원전에서 확인한 사실과, 그 사실에서 나온 추론을 나눠 적습니다.

확인한 사실:

- 유실 회차(r3)만 실험이 끝났을 때 파티션 0 리더 에포크가 2 였습니다. 검증기 로그의 FetchPosition 은 `leader=id 3, epoch=2` 이고 `topic-after.txt` 의 리더도 죽였던 브로커 3 입니다. 리더가 브로커 3 → 다른 브로커(에포크 1) → 재기동한 브로커 3(에포크 2)으로 두 번 바뀌었습니다. 무유실 4회(r1 · r2 · r4 · r5)는 에포크 1 로 끝났습니다. 리더가 한 번만 바뀌었습니다.
- 유실 123건은 파티션 0 에서 61건, 파티션 1 에서 62건입니다. 키 해시로 파티션이 정해져 회차마다 파티션별 기대 건수가 같습니다(100,134 · 100,170 · 99,696). r3 의 끝 오프셋은 100,073 · 100,108 · 99,696 입니다.
- 리더를 죽인 순간(t≈20.5초)에는 프로듀서가 곧바로 연결 끊김을 보고 메타데이터를 다시 받았습니다(`run.log` 의 「Node 3 disconnected」).
- 원전([Kafka 3.9.1 `KafkaApis.scala`](https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/server/KafkaApis.scala) handleProduceRequest): acks 0 생산 요청을 처리하다 오류가 나면 브로커는 응답 대신 연결을 닫습니다. 주석은 "since no response is expected by the producer, the server will close socket server so that the producer client will know that some error has happened and will refresh its metadata" 입니다.
- acks 1 이상에도 에포크 2 로 끝난 회차가 있습니다(P1 r4 · P2 r5 · P2 대가 확인 · P3 r1). 이들은 유실이 없었고 멱등을 끈 P3 r1 은 중복 키 2 가 났습니다.

추론(직접 관측하지 않음):

- 유실은 리더를 죽인 순간이 아니라, 재기동한 브로커가 우선 리더(preferred leader)로 리더를 되찾는 순간에 났습니다. 프로듀서는 메타데이터를 새로 받기 전까지 이전 리더에 보내고 이전 리더는 「리더 아님」 오류를 냅니다. acks 0 이라 브로커는 연결을 닫고 그 연결에 실려 있던 요청은 프로듀서가 모른 채 사라집니다. 파티션 1 의 62건은 같은 브로커 연결에 함께 실려 있던 요청으로 보입니다. 파티션 1 의 리더가 에포크 1 의 파티션 0 리더와 같은 브로커였는지는 기록에 없어 확인하지 못했습니다.
- 리더 되찾기는 브로커의 주기 점검에 따라 일어납니다. 점검 주기 `leader.imbalance.check.interval.seconds` 는 기본 300초이고 `auto.leader.rebalance.enable` 은 기본 true 입니다([Kafka 3.9 Broker Configs](https://kafka.apache.org/39/documentation.html#brokerconfigs_leader.imbalance.check.interval.seconds)). 60초 실행 안에 이 점검이 든 회차가 r3 하나였다고 보면 5회 중 1회가 설명됩니다. 점검 시각은 기록하지 않았습니다.
- acks 1 이상은 같은 오류를 응답으로 받아 재시도하므로 잃지 않습니다. 멱등이 없으면 그 재시도가 중복이 됩니다(P3 r1).

이 추론이 맞다면 가설은 잃는 시점을 잘못 잡았습니다. acks 0 이 잃은 순간은 리더가 바뀔 때(되돌아올 때 포함)이고 그것이 측정 시간 안에 일어난 회차가 하나였습니다. 확인하려면 재기동 뒤 리더 되찾기를 `kafka-leader-election` 도구로 명시적으로 일으켜 모든 회차에 같은 사건을 넣습니다.

## 대가 확인 (P2 에서 브로커 둘을 내림, 1회)

t≈20.5초에 파티션 0 리더(브로커 1)와 브로커 2 를 SIGKILL, t≈40.5초에 둘 다 재기동했습니다.

| 지표 | 값 |
|---|---|
| 주 프로듀서 확인 누계 | t=20.5\~44초 동안 99,995 에서 멈춤(모든 파티션의 ISR 이 1 로 줄어 min.insync.replicas 2 미달) → 재기동 뒤 재시도로 300,000 모두 확인, 오류 0 · 유실 0 · 중복 0 |
| 탐침(재시도 0, 1초에 1건) | t=1\~19초 ok, t=20.4\~25.4초 TimeoutException 6건, t=26.4\~43.4초 NotEnoughReplicasException 18건, t=44.4초부터 ok |

브로커가 쓰기를 거부한 것은 NotEnoughReplicasException 으로 확인됐습니다. 기본 프로듀서는 이 오류를 재시도하므로 정지가 delivery.timeout.ms(기본 120초) 안에 끝나면 호출자에게는 오류 없이 지연만 보입니다.
