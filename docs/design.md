# 실험 구성 설계

이 문서는 두 실험이 어떤 구성 요소로 이루어지고, 로그가 어느 단계에서 유실되거나 중복되는지 답합니다. 가설과 설정값은 [method.md](method.md), 결과는 [results.md](results.md) 에 있습니다.

## 시스템 컨텍스트 다이어그램

실험 대상인 로그 파이프라인이 외부와 무엇을 주고받는지 나타냅니다. 두 실험은 서로 다른 토픽을 쓰고 따로 측정합니다. 토픽은 회차마다 새로 만듭니다.

```mermaid
flowchart LR
  P(["로그 발행<br/>(부하 생성)"])
  subgraph M["메모리 상한 실험"]
    T1["Kafka 토픽"]
    C["로그 컨슈머<br/>출력 버퍼에서 외부로 전송"]
  end
  subgraph L["적재 중단 실험"]
    T2["Kafka 토픽"]
    S["Kafka Connect<br/>Elasticsearch 싱크 커넥터"]
    E[("Elasticsearch")]
  end
  P --> T1
  P --> T2
  T1 --> C
  T2 --> S
  S --> E
```

두 실험은 따로 실행합니다. 메모리 상한 실험의 자원을 철거한 뒤 적재 중단 실험을 시작합니다.

## 컨테이너 다이어그램: 메모리 상한 실험

Rancher Desktop VM(6GiB · 4코어) 하나에 Kafka 컨테이너와 k3s 노드가 함께 있습니다. 노드가 파드에 할당할 수 있는 메모리(allocatable)는 1Gi 로 제한했습니다.

```mermaid
flowchart LR
  subgraph H["호스트 (macOS)"]
    direction TB
    PR["로그 프로듀서<br/>Java"]
    K6["k6<br/>초당 50건"]
    W["상태 감시<br/>2초 주기"]
  end
  subgraph VM["Rancher Desktop VM"]
    direction LR
    KF["Kafka 브로커<br/>Docker 컨테이너, 768MiB"]
    subgraph N["k3s 노드 (할당 가능 1Gi)"]
      direction TB
      CP["컨슈머 파드<br/>메모리 설정 4종 중 하나"]
      NP["이웃 파드<br/>128MiB 버퍼를 읽고 쓰는 HTTP 서버"]
    end
    SA["cgroup 수집<br/>1초 주기"]
  end
  PR -->|"localhost:9092"| KF
  KF -->|"29092"| CP
  K6 -->|"NodePort 30080"| NP
  W -.->|"파드 · 노드 상태 조회"| N
  SA -.->|"메모리 사용량"| N
```

이웃 파드는 컨슈머와 같은 노드에서 실행되는 별개 서비스입니다. 컨슈머가 메모리를 많이 쓸 때 다른 서비스가 받는 영향(noisy neighbor)을 응답 시간으로 확인합니다.

## 컨테이너 다이어그램: 적재 중단 실험

Kafka · Kafka Connect · Elasticsearch 세 구성 요소를 Docker Compose 로 실행합니다. 회차 실행기는 호스트에서 실행하고 로그 발행, 장애 주입, 건수 집계를 모두 맡습니다.

```mermaid
flowchart LR
  R["회차 실행기<br/>Java, 호스트에서 실행"]
  KF["Kafka 브로커<br/>768MiB"]
  CN["Kafka Connect<br/>Elasticsearch 싱크 커넥터, 1GiB"]
  ES[("Elasticsearch<br/>단일 노드, 1GiB")]
  R -->|"초당 1,000건 발행"| KF
  KF --> CN
  CN -->|"문서 적재"| ES
  R -.->|"장애 주입: 강제 종료(SIGKILL)"| CN
  R -.->|"장애 주입: 30초 정지<br/>집계: 키별 문서 수"| ES
```

## 동적 다이어그램: 컨슈머가 종료될 때 로그가 유실되는 순서

리스너는 로그를 출력 버퍼에 넣고 바로 반환합니다. Spring Kafka 의 기본 커밋 방식(`AckMode.BATCH`)은 `poll()` 로 받은 레코드의 리스너 처리가 모두 끝나면 오프셋을 커밋합니다([Committing Offsets](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/message-listener-container.html#committing-offsets)). 따라서 출력 버퍼의 로그가 전송을 마쳤는지 기다리지 않고 커밋합니다.

```mermaid
sequenceDiagram
  autonumber
  participant K as Kafka
  participant L as 리스너
  participant B as 출력 버퍼
  participant X as 외부 전송
  K->>L: poll() 로 로그 묶음 전달
  L->>B: 로그 추가 (상한 없음)
  L->>K: 오프셋 커밋
  B->>X: 초당 2,000건 전송 (커밋과 무관하게 진행)
  Note over L,B: 컨슈머 종료. 버퍼에 남은 로그가 사라짐
  L->>K: 재시작 뒤 커밋된 오프셋부터 소비
  Note over K,X: 커밋됐지만 전송하지 못한 로그는 다시 받지 않음
```

## 동적 다이어그램: Kafka Connect 가 종료될 때 로그가 중복되는 순서

싱크 커넥터는 최소 한 번(at least once) 전달하므로, 적재한 뒤 커밋하기 전에 종료되면 같은 로그를 다시 적재합니다. 중복 여부는 문서 ID 를 정하는 방식에 따라 달라집니다.

```mermaid
sequenceDiagram
  autonumber
  participant K as Kafka
  participant C as Kafka Connect
  participant E as Elasticsearch
  K->>C: 로그 전달
  C->>E: 문서 적재
  Note over C: 오프셋 커밋 전 강제 종료
  C->>K: 재시작 뒤 마지막 커밋 오프셋부터 소비
  K->>C: 같은 로그 전달
  alt 결정적 ID (토픽 + 파티션 + 오프셋)
    C->>E: 같은 ID 로 덮어씀. 중복 없음
  else 자동 생성 ID
    C->>E: 새 ID 로 추가. 중복 발생
  end
```

## 결정과 근거

| 결정 | 근거 |
|---|---|
| 노드의 할당 가능 메모리를 1Gi 로 제한 | VM 전체의 메모리가 고갈돼 노드가 NotReady 가 되는 것을 막고 파드 영역 안에서 메모리 부족을 재현합니다. |
| 컨슈머를 Deployment 없이 단독 파드로 실행 | 축출된 파드가 다시 만들어지지 않고 남아 종료 상태를 확인할 수 있습니다. |
| 리스너를 멈춰 적체를 생성 | 적체를 만드는 이벤트(`LONG`)가 지정한 건수가 쌓일 때까지 리스너를 멈춥니다. 회차마다 같은 양의 적체에서 소비를 시작할 수 있습니다. |
| 건수를 메모리 매핑 파일에 기록 | 프로세스가 SIGKILL 로 종료돼도 마지막 값이 남습니다. |
| 이웃 파드의 메모리를 JVM 힙 밖에 할당 | 1차 측정의 메모리 상한 256Mi 안에 128MiB 버퍼와 JVM 을 함께 두기 위해서입니다. 2차 측정에서는 상한을 384Mi 로 올렸습니다. |
| Kafka Connect 를 `docker kill` 대신 VM 에서 SIGKILL | `docker kill` 은 수동 정지로 취급돼 재시작 정책이 적용되지 않을 수 있습니다. |
