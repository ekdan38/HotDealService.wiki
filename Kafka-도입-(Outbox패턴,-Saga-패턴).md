## **개요**

현재 MS 간 비동기 통신을 위해 **"Outbox + 이벤트 + 스케쥴러 + FeignClient"** 조합을 사용하고 있다.

이 구조는 Outbox 패턴을 통해 **비즈니스 로직과 이벤트 저장 간의 트랜잭션 원자성을 보장**하고, 스케쥴러가 Outbox 테이블의 이벤트를 조회한 뒤 **FeignClient를 통해 다른 MS로 비동기 통신** 하는 방식이다.

하지만 **FeignClient는 본질적으로 동기 호출 방식**이기 때문에, 요청을 보낸 스레드는 응답을 받을 때까지 블로킹된다.    
이는 처리량과 지연시간에 한계를 야기한다.

이러한 이유로, **Kafka 기반의 진정한 비동기 메시징 시스템** 으로 전환하고, **Saga 패턴**을 도입하여 분산 트랜잭션과 보상 트랜잭션을 관리하고자 한다.

---

## **현재 시스템의 흐름도**

<img src="https://github.com/user-attachments/assets/c1224e77-8ec9-4535-b5e3-498d972435b6" height="100%">


**주문 처리 시스템의 통신 흐름**

주문 처리는 위 흐름도와 같이 MS간 통신을 하며 이루어진다.

상품 주문 시 **"상품 주문 가능 여부 확인 및 재고 테이블 점유 -> 결제 생성 -> 결제 처리 -> 결제 결과에 따른 주문, 재고 반영"**

이러한 주요 과정은 다음과 같은 방식으로 통신한다.

**1\. 동기 통신**

-   **상품 주문 요청** : OrderService에서 HotDealService로 "상품 주문 가능 여부 확인 및 재고 테이블 점유"
    -   **방식 :** FeignClient를 이용한 동기 통신으로, OrderService는 HotDealService의 응답을 기다린다.
    -   **목표 :** 재고 점유의 즉각적인 성공 실패를 통해 주문 가능 여부 확인하여, 상품 구매 가능 여부 보장
-   **결제 생성 요청 :** OrderService에서 HotDealService로의 통신이 완료된 후 PaymentService로 "결제 생성"
    -   **방식** : FeignClient를 이용한 동기 통신으로, OrderService는 PaymentService의 응답을 기다린다.
    -   **목표** : 결제를 위해 결제를 생성

**2\. 비동기 통신**

-   **나머지 요청** : 결제 결과 기반 이후 모든 후속 처리 (주문, 재고 처리)
    -   **방식** : **"Outbox + 이벤트 + 스케쥴러 + FeignClient" 조합의 비동기 처리 방식 사용**
    -   **목표** : 결제 이후 결과를 비동기적으로 처리하여 서비스 간의 의존성을 낮추고 시스템의 응답 시간 개선

---

## **현재 시스템 개요**

현재 시스템은 **Outbox 패턴 + 이벤트 + 스케줄러 + FeignClient** 조합으로 비동기 통신을 구현하고 있다.  
비즈니스 로직 트랜잭션 안에서 결제 결과와 Outbox 이벤트를 함께 저장하여 원자성을 보장하고,  
스케줄러가 PENDING 또는 FAILED 상태의 Outbox 이벤트를 조회 후 IN\_PROGRESS로 변경한 뒤 FeignClient를 통해 다른 서비스로 요청을 보낸다.

이후

-   `@TransactionalEventListener(phase = AFTER\_COMMIT)`
-   `@Async`

가 적용된 `EventListener`가 해당 이벤트를 처리하여 주문 상태 변경 및 재고 반영 로직을 수행한다.

---

## **현재 구조의 문제점**

1\. **FeignClient의 동기 호출 한계**

-   FeignClient는 HTTP 기반 **동기 호출** 라이브러리다.
-   Outbox를 통해 비동기적으로 이벤트를 발행하더라도, 실제 호출은 여전히 동기 방식이므로 호출 스레드가 응답을 기다리며 블로킹된다.
-   결과적으로 처리량이 감소하고, 지연 시간이 증가한다.

2\. **지속적인 재시도에 따른 리소스 낭비**

-   스케줄러는 `FAILED` 또는 `PENDING` 상태의 Outbox 이벤트를 주기적으로 재처리한다.
-   이는 **Resilience4J의 Retry와 CircuitBreaker**의 Fallback 처리 후에도 동일하게 발생하며,  
    장기간 해결되지 않는 오류가 재시도 대상에 계속 남아 불필요한 자원 소모로 이어진다.
-   **실패를 확정짓고 보상 트랜잭션으로 전환하는 로직이 부재하다.**

3\. **스케줄러 기반 Polling Publisher의 한계**

-   CDC 방식 대신 스케줄러 Polling 방식을 채택했지만, 빠른 메시지 처리를 위해 100~500ms 주기를 사용해야 했다.
-   이는 **RDB I/O 부하**를 증가시키고, 전체 시스템 성능 저하로 이어졌다.

---

## **개선 필요성**

1.  **진정한 비동기 처리 도입**
    -   **메시지 브로커(Kafka 등)**를 두어 완전한 비동기 통신 구현
    -   처리량 확장성 확보 및 지연 시간 감소
2.  **Saga 패턴 도입**
    -   일시적 오류는 재시도하되, 지속적 오류는 **보상 트랜잭션**을 통해 이전 상태로 롤백
    -   분산 트랜잭션의 일관성 확보
3.  **서비스 간 결합도 완화**
    -   Feign 통신을 최소화하고, 메시지 브로커를 통한 간접 통신으로 의존성 낮춤
4.  **내결함성 강화**
    -   메시지 브로커의 영구 저장 기능을 활용해 Consumer 장애 시에도 메시지 유실 방지
    -   브로커 장애 시에도 Outbox를 통한 복구 가능
5.  **Feign 방식도 사용**
    -   특정 경우에는 Feign방식이 더 효율적
        -   부하 상황에서 batch가 쌓여 buffer에서 kafka broker로 sender가 처리하지 못해 **TimeoutException 발생**
        -   `linger.ms`, `batch.size` 조정을 통해 batch를 더 모아서 혹은 더 짧은 주기로 sender가 처리하길 원했지만 **kafka broker에 전송하는 작업 자체가 처리되지 않음**
        -   `request.timeout`, `delivery.timeout` 조정 시 **부하 종료 후 kafka broker에 저장**되는 모습을 보임
            -   \=> cpu, memory자체의 부하로(사용률 각각 98% 근접 유지) **작업을 할당받지 못하는것으로 판단**
        -   따라서 비교적 빠르게 비동기로 처리되어야 하는 로직은 Feign 방식 사용하며 **실패 건에 대한 `retryCount`를 기록**해서 **특정 횟수 초과 시 `ABORTED`** 처리하여 수동으로 처리 가능

---

## **메시지 브로커 도입 배경 및 선정**

MSA 환경에서 서비스 간 비동기 통신이 빈번하게 발생하며, 대량의 이벤트 데이터를 **유실 없이**, 그리고 **재처리 가능**하게 처리할 기반이 필요했다.  
특히 Outbox 패턴과 결합하여 안정적인 이벤트 발행/소비 구조를 구축하는 것이 목표였다.

### **Kafka vs RabbitMQ**

비동기 메시지 브로커를 선택할 때 Kafka와 RabbitMQ를 두고 고민했다.

각각 장단점이 존재하고 목적과 환경에 따라 선택이 달라질 수 있다. Kafka를 선택했는데 그 이유를 RabbitMQ와 비교해보았다.

**1\. RabbitMQ**

-   **특징**
    -   AMQP 프로토콜 기반의 전통적인 메시지 큐 시스템
    -   메시지를 큐에 저장하고, 소비되면 큐에서 삭제
-   **장점**
    -   구현이 비교적 단순하고 빠른 도입 가능
    -   메시지 라우팅 기능이 강력
    -   소규모 트래픽 환경에서 안정적
-   **단점**
    -   기본적으로 소비 후 메시지가 삭제되어 재처리나 장기 보존이 어려움
    -   매우 높은 처리량이 필요한 경우 성능 한계에 부딪힐 수 있음
    -   클러스터링은 가능하지만 구조가 복잡하고 관리 부담이 큼

**2\. Kafka**

-   **특징**
    -   로그 기반의 분산 스트리밍 플랫폼
    -   메시지를 디스크에 **로그 형태로 저장**하고, 컨슈머가 오프셋을 기반으로 읽음
-   **장점**
    -   매우 높은 처리량과 수평 확장성
    -   동일 메시지를 여러 컨슈머 그룹에서 독립적으로 소비 가능
    -   토픽 파티션 단위로 순서 보장
    -   디스크에 장기간 메시지 보관 가능 → 재처리, 복구 용이
    -   Outbox 패턴과 궁합이 좋아 이벤트 발행/소비 구조를 안정적으로 구성 가능
-   **단점**
    -   운영 복잡도와 초기 학습 곡선이 높음
    -   소규모 트래픽 환경에서는 과한 선택이 될 수 있음

### **Kafka 선택 이유**

HotDeal 프로젝트는 다음과 같은 사항들을 목표로 하고 있다.

1.  **대량 이벤트 처리 :** 단기간에 많은 이벤트 처리
2.  **확장성 용이** : 서비스 처리량을 위해 ScaleOut 용이
3.  **메시지 유실 방지 :** 메시지는 유실되지 않고 오류 상황시 추후 재처리 되어야 함
4.  **재처리 용이성 :** 장애나 로직 수정 시 과거 이벤트 재소비 가능해야 함
5.  **Outbox 패턴과의 궁합 :** 트랜잭션 원자성을 유지하며 안정적으로 발행

이 조건에 따라, 높은 처리량, 확장성, 재처리 기능을 모두 갖춘 **Kafka**를 최종 선택했다.

---

## **개선 후 로직 구조**

기존에는 모든 이벤트를 스케쥴러가 Outbox 테이블에서 Polling하여 발행 -> RDB I/O 부하로 야기 됨.

개선 후 비즈니스 로직 트랜잭션 내부에서 Outbox 저장과 이벤트 발행을 처리하여 스케쥴러 의존도를 낮추고 성능 개선

이벤트의 분류 (Kafka, Feign)로 이벤트 리스너에서 이벤트 분기 처리

### **변경점**

-   Outbox 패턴 유지 : 비즈니스 로직과 이벤트 저장의 트랜잭션 원자성 보장
-   스케줄러 역할 축소 : 실패, 지연된 이벤트 재처리만 담당
-   이벤트 발행 시점 : 트랜잭션 Commit 후 비동기 처리
-   Feign, Kafka 혼합 사용 : 상황에 따라 Feign(비동기 처리), Kafka 사용
-   Saga(코레오그래피) 적용 : 분산 트랜잭션 간 원자성 보장을 위해 트랜잭션 분리 및 예외 발생 시 보상 트랜잭션 처리

### **이벤트 발행 흐름**

#### **1\. Outbox 저장 + 이벤트 발행**

1.  **비즈니스 로직 트랜잭션**
    -   도메인 로직 처리
    -   Outbox 테이블에 이벤트 저장
    -   이벤트 발행
2.  **EventListener**
    -   `@TransactionalEventListener(phase = TransactionPhase.AFTER\_COMMIT)` + `@Async`
    -   트랜잭션 Commit 후 비동기 실행 보장
    -   Commit 성공 시 이벤트의 분류에 따라 Feign, Kafka 로직 처리 

이로 인해 비즈니스 로직과 이벤트 발행의 **원자성 보장 가능**

#### **2.1. Kafka Producer**

-   **메시지 produce 결과 처리를 위한 CompletableFuture Callback** 활용
    -   **성공** : Outbox.Status = `PUBLISHED`
    -   **실패** : Outbox.Status = `FAILED`
-   상태 변경은 **`REQUIRES\_NEW` 트랜잭션**에서 처리
-   **예외 처리**
    -   **send() 자체 예외** : try-catch로 잡아 Outbox.Status = `FAILED`
    -   **Callback 중 예외 발생** : Outbox.Status = `FAILED` 
-   **Kafka Retry 설정**
    -   `delivery.timeout.ms`, `retry.backoff.ms` 활용
    -   재시도 소진 시 Outbox.Status = `FAILED` 처리
-   **멱등성 보장**  
    -   `enable.idempotence = true` 설정
    -   Consumer 쪽 로직에서 멱등성 구현
-   실패 이벤트는 스케줄러가 재시도

#### **2.2. Feign 발행**

-   응답 성공, 실패에 따라 Outbox.Status 변경
-   CircuitBreaker + Retry 적용
-   재시도 횟수 초과 시 보상 트랜잭션 수행 (Saga 유사)
-   실패 이벤트는 스케줄러가 재시도

#### **3\. 스케줄러 변경**

-   **기존** : 모든 `PENDING` 이벤트 Polling → 100~500ms 주기 → RDB I/O 과부하
-   **개선** : 다음 조건만 재시도
    1.  `FAILED` 상태 Outbox
    2.  `PENDING`이지만 `created\_at`이 오래된 Outbox
-   **효과** : 스케줄러 주기 길게 설정 가능 → RDB 부하 완화, 전체 성능 향상

#### **4\. Kafka Consumer**

-   `@KafkaListener` 사용
-   토픽 메시지 수신 후 도메인 로직 처리
-   일시적인 예외, 영구적인 예외 분리 후 `@RetryableTopic`으로 재시도 및 영구적인 예외는 DLT 발행
    -   DLT로 발행된 메시지는 추후 보완 로직 작성, 수동 처리 가능
-   **Saga(코레오그래피) 적용**
    -   소비 과정에서 도메인 조건 불일치 시 **보상 트랜잭션 메시지** 발행
    -   ex) 결제 결과에 따른 주문 처리 메시지 수신 → 주문 상태 변경 실패로 인한 메시지 수신 → 재고 점유 롤백

---

## **개선 과정**

### **1\. Outbox Entity**

기존 Outbox는 이벤트마다 개별적인 Entity를 생성하여 관리했다.

이러한 구조에서는 복잡성이 증가하고 유지보수를 어렵게 만드는 원인이 되었다. 

이러한 문제를 해결하기 위해, 단일 테이블로 관리하는 방식으로 개선했다.

-   **id**: 고유 식별자
-   **aggregate\_type**: 이벤트가 발생한 도메인의 타입 (ex: ORDER, PAYMENT)
-   **aggregate\_id**: 해당 도메인의 ID (ex: orderId, paymentId)
-   **event\_type**: 발생한 이벤트의 타입 (ex: OrderCreated, PaymentCompleted)
-   **delivery\_method** : Feign인지 Kafka인지 구분
-   **payload**: 실제 이벤트 데이터를 저장(JSON)
-   **created\_at**: 이벤트가 최초 저장된 시간
-   **modified\_at:** 이벤트가 변경된 시간
-   **published\_at**: 이벤트가 최종적으로 발행된 시간
-   **outbox\_status**: 이벤트의 처리 상태
-   **try\_count**: 재시도 횟수

Outbox의 처리 과정은 outbox\_status로 관리된다.

-   **PENDING** : 이벤트 발행 후 Kafka에 produce 전
-   **PUBLISHED** : Kafka에 produce 성공
-   **FAILED** : Kafka에 produce 실패로 스케줄러에 의해 재시도 대상
-   **ABORTED** : 재시도 횟수 초과로 재시도 횟수를 초과하여 더이상 재시도 하지 않음. 수동으로 원인 분석 후 처리
-   **IN\_PROGRESS** : 스케줄러에 의해 재시도 진행중으로 스케줄러의 중복 실행을 방지했지만 혹시나 발생할 동시성 문제를 위해 사용 

Kafka 발행에 성공했더라도 status 업데이트 트랜잭션이 실패하여 **PENDING** 상태로 남는 경우가 발생할 수 있다.

이를 포함하여 FAILED 상태의 이벤트들은 **OutboxScheduler**에 의해 일정 주기마다 다시 Kafka에 발행 처리된다.

이 과정을 통해 **최소 한 번의 메시지 발행**을 보장할 수 있게된다.

<details><summary>
<b>Outbox.java</b>
</summary>

``` java
@Entity
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@Table(name = "outbox",
        indexes = {@Index(name = "idx_outbox_status", columnList = "outbox_status"),
                   @Index(name = "idx_event_type", columnList = "event_type")})
public class Outbox extends TimeEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    // Outbox 발행 도메인
    @Column(nullable = false)
    @Enumerated(value = EnumType.STRING)
    private AggregateType aggregateType; // 예: "ORDER", "PAYMENT"

    // 발행 도메인의 PK
    @Column(nullable = false)
    private String aggregateId;   // 예: orderId, paymentId

    // 이벤트 발행 타입
    @Column(nullable = false)
    @Enumerated(value = EnumType.STRING)
    private EventType eventType;     // 예: "order.created", "payment.requested"

    // 이벤트 처리 타입
    @Column(nullable = false)
    @Enumerated(value = EnumType.STRING)
    private OutboxDeliveryMethod deliveryMethod;

    // 이벤트 데이터 Json
    @Column(nullable = false)
    private String payload;       // 실제 이벤트 데이터 (JSON String)

    // PENDING, PUBLISHED, FAILED
    @Enumerated(value = EnumType.STRING)
    private OutboxStatus outboxStatus;

    // 재시도 횟수
    @Column(nullable = false)
    private Integer tryCount;

    // 발행 날짜
    private LocalDateTime publishedAt;

    private Outbox(AggregateType aggregateType, String aggregateId, EventType eventType, OutboxDeliveryMethod deliveryMethod, String payload) {
        this.aggregateType = aggregateType;
        this.aggregateId = aggregateId;
        this.eventType = eventType;
        this.deliveryMethod = deliveryMethod;
        this.payload = payload;
        this.outboxStatus= OutboxStatus.PENDING;
        this.tryCount = 0;
        this.publishedAt = null;
    }

    // 생성 메서드
    public static Outbox create(AggregateType aggregateType, String aggregateId, EventType eventType, OutboxDeliveryMethod deliveryMethod, String payload) {
        return new Outbox(aggregateType, aggregateId, eventType, deliveryMethod, payload);
    }

    public void updateToPublished(){
        this.outboxStatus = OutboxStatus.PUBLISHED;
        this.publishedAt = LocalDateTime.now().truncatedTo(ChronoUnit.MILLIS);
    }

    public void updateToFailed(){
        this.outboxStatus = OutboxStatus.FAILED;
        tryCount++;
    }

    public void updateToAborted(){
        this.outboxStatus = OutboxStatus.ABORTED;
    }

    public void updateToInProgress(){
        this.outboxStatus = OutboxStatus.IN_PROGRESS;
    }
}
```
</details>


### **2\. OutboxService**

outbox 생성, status 변경 담당 로직이다.

outbox의 status 변경 메서드 호출 시 호출하는 로직에 트랜잭션이 걸려있지 않지만 Kafka에 발행 혹은 Feign 처리 완료 후 outbox의 status 변경 자체의 실패 가능성을 염두하여 `@Tranactional(propagation = Propagation.REQUIRES\_NEW)` 트랜잭션을 사용하여 분리된 트랜잭션임을 명시해줬다.

status 변경 실패 시, 별도의 작업은 하지 않고 추후 스케쥴러에 의해 재시도 되도록 한다.

이로인해 동일 메시지가 처리될 가능성이 존재하기에 consumer 쪽에서 멱등성을 보장해야한다.


<details><summary>
<b>OutboxService.java</b>
</summary>

``` java
@Service
@RequiredArgsConstructor
@Slf4j(topic = "[OutboxService]")
public class OutboxService {

    private final OutboxRepository outboxRepository;

    @Transactional
    public Outbox save(Outbox outbox){
        return outboxRepository.save(outbox);
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void updateToPublished(Long outboxId){
        Optional<Outbox> optionalOutbox = outboxRepository.findById(outboxId);
        if(optionalOutbox.isPresent()){
            Outbox outbox = optionalOutbox.get();
            outbox.updateToPublished();
            outboxRepository.save(outbox);
        }
        else{
            log.warn("outboxId = {} PUBLISHED 업데이트 실패", outboxId);
        }
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void updateToFailed(Long outboxId){
        Optional<Outbox> optionalOutbox = outboxRepository.findById(outboxId);
        if(optionalOutbox.isPresent()){
            Outbox outbox = optionalOutbox.get();
            outbox.updateToFailed();
            outboxRepository.save(outbox);
        }
        else{
            log.warn("outboxId = {} FAILED 업데이트 실패", outboxId);
        }
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void updateToAborted(Long outboxId){
        Optional<Outbox> optionalOutbox = outboxRepository.findById(outboxId);
        if(optionalOutbox.isPresent()){
            Outbox outbox = optionalOutbox.get();
            outbox.updateToAborted();
            outboxRepository.save(outbox);
        }
        else{
            log.warn("outboxId = {} Aborted 업데이트 실패", outboxId);
        }
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void updateToInProgress(Long outboxId){
        Optional<Outbox> optionalOutbox = outboxRepository.findById(outboxId);
        if(optionalOutbox.isPresent()){
            Outbox outbox = optionalOutbox.get();
            outbox.updateToInProgress();
            outboxRepository.save(outbox);
        }
        else{
            log.warn("outboxId = {} IN_PROGRESS 업데이트 실패", outboxId);
        }
    }

}
```
</details>

### **3.** **OutboxEvent**

이벤트를 발행하고 처리하기 위한 객체이다. 

-   **outboxId** : outbox의 ID
-   **eventType** : 발생한 이벤트 타입
-   **deliveryMethod** : Feign인지 Kafka인지 구분
-   **payload** : Json 형태로 직렬화된 String 타입의 실제 이벤트 데이터

<details><summary>
<b>OutboxEvent.java</b>
</summary>

```java
@Getter
public class OutboxEvent {

    // outboxId
    private final Long outboxId;
    // 발생한 eventType
    private final EventType eventType;
    // KAFKA, FEIGN
    private final OutboxDeliveryMethod deliveryMethod;
    // Json
    private final String payload;

    public OutboxEvent(Outbox outbox) {
        this.outboxId = outbox.getId();
        this.eventType = outbox.getEventType();
        this.deliveryMethod = outbox.getDeliveryMethod();
        this.payload = outbox.getPayload();
    }

}
```
</details>


### **4\. 비즈니스 로직**

비즈니스 로직 트랜잭션 내에서 비즈니스 로직 수행 및 outbox저장을 처리하여 원자성 보장

이후, outbox이벤트를 발행하여 처리한다. 

발행된 이벤트는 "`@TransactionalEventListener(phase = TransactionPhase.AFTER\_COMMIT`) + `@Async`**"가 적용된 EventListener에 의해 **트랜잭션 commit 후** 처리된다.

<details><summary>
<b>PaymentService.java</
</summary>

``` java
   @Transactional
    @Override
    public PaymentPerformResponseDto performPayment(Long userId, PaymentPerformRequestDto requestDto) {
        // 1. paymentSession 조회 및 존재 검증
        PaymentSession session = getSessionAndValidate(userId, requestDto);

        // 2. payment 조회 및 존재 검증
        Payment payment = getPaymentAndValidate(userId, session);

        // 4. pg 사 결제 시뮬레이션 (80% 성공)
        boolean paymentResult = simulatePayment(payment.getExpireAt(), requestDto.getAmount(), session);

        // 결제 처리
        // 결제 성공 처리
        if(paymentResult){
            session.updateStatusToSuccess();
            payment.updateToSuccess(session.getId());
        }
        // 결제 실패 처리
        else {
            session.updateStatusToFail();
            payment.updateToFail(session.getId());
        }
        // 5. outbox 생성 및 save
        Outbox outbox = saveOutbox(payment.getId(), payment.getOrderId(), userId, payment.getPaidAt(), paymentResult, OutboxDeliveryMethod.KAFKA);

        // 6. outbox 이벤트 발행
        eventPublisher.publishEvent(new OutboxEvent(outbox));

        // 7. 응답 Dto 반환
        return new PaymentPerformResponseDto(session.getStatus().name(), payment.getTransactionId());
    }

    private Outbox saveOutbox(Long paymentId, String orderId, Long userId, LocalDateTime paidAt, boolean paymentResult, OutboxDeliveryMethod deliveryMethod){
        try{
            PaymentResultEventDto payloadDto = new PaymentResultEventDto(orderId, userId, paymentResult, paidAt);
            String payload = objectMapper.writeValueAsString(payloadDto);
            return outboxService.save(Outbox.create(AggregateType.PAYMENT, paymentId, EventType.PAYMENT_RESULT, deliveryMethod, payload));

        }catch (Exception e){
            log.error("결제 처리 중 오류 발생. errorMessage = {}", e.getMessage());
            throw new PaymentException(ErrorCode.PAYMENT_INTERNAL_SERVER_ERROR);
        }
    }
```
</details>


### **5\. EventListener**

OutboxEvent.deliveryMethod를 통해 Feign, Kafka 요청을 분기하여 이벤트를 처리한다.

"**`@TransactionalEventListener(phase = TransactionPhase.AFTER\_COMMIT)` + `@Async`**" 을 사용하여 비즈니스 로직의 트랜잭션 commit 후 이벤트 처리 보장.

<details><summary>
<b>EventListener.java</b>
</summary>

``` java
@Component
@RequiredArgsConstructor
@Slf4j(topic = "[OutboxEventListener]")
public class OutboxEventListener {
    private final ExternalServiceInvoker externalServiceInvoker;
    private final KafkaMessageProducer kafkaMessageProducer;

    @Async("EventExecutor")
    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void handleSendEvent(OutboxEvent event) {
        OutboxDeliveryMethod deliveryMethod = event.getDeliveryMethod();

        // Feign
        if(deliveryMethod.equals(OutboxDeliveryMethod.FEIGN)){
            //ExternalServiceInvoker 로 처리 요청
            externalServiceInvoker.invokeFeignService(event);
        }
        // Kafka
        else if(deliveryMethod.equals(OutboxDeliveryMethod.KAFKA)){
            // KafkaMessageProducer 로 처리 요청
            kafkaMessageProducer.produceMessage(event);
        }
    }
}
```
</details>




### **6\. Feign 처리**

FeignClient를 처리하는 로직으로 Resilience4J 의 Retry & CircuitBreaker을 적용하여 회복 탄력성을 보장한다.

Feign 요청에 대한 응답이 정상적으로 처리되면 성공, CircuitBreaker, Retry Fallback 메서드를 타게되면 실패로 간주한다.

이때, CircuitBreaker, Retry Fabllback을 통한 실패는 추후 스케줄러를 통해 재시도 한다.

-   **성공** : Outbox.status = `PUBLISHED`
-   **실패** : Outbox.status = `FAILED`


<details><summary>
<b>ExternalServiceInvoker.java</b>

</summary>

``` java
@Component
@RequiredArgsConstructor
@Slf4j(topic = "[ExternalServiceInvoker]")
public class ExternalServiceInvoker {

    private final Resilience4JPaymentServiceClient resilience4JPaymentServiceClient;
    private final OutboxService outboxService;
    private final ObjectMapper objectMapper;

    public void invokeFeignService(OutboxEvent event){
        EventType eventType = event.getEventType();
        Long outboxId = event.getOutboxId();

        try{
            // EventType에 따른 처리
            // PaymentCreate 요청 처리
            if(eventType == EventType.PAYMENT_CREATE){
                // 1. Event 의 payload 에서 payload => requestDto 변환
                PaymentCreateRequestDto requestDto = objectMapper.readValue(event.getPayload(), PaymentCreateRequestDto.class);
                // 2. FeignClient 요청
                PaymentCreateResponseDto responseDto = resilience4JPaymentServiceClient.createPayment(requestDto);
                // 3. FeignClient 성공/실패 처리
                handleFeignResponse(outboxId, eventType, responseDto.isSuccess(), responseDto.isRetriable());
            }
        }
        // 처리할 수 없는 예외 발생
        catch (Exception e){
            handleException(outboxId, eventType, e.getMessage());
        }
    }

    // FeignClient 성공/실패 처리
    private void handleFeignResponse(Long outboxId, EventType eventType, boolean success, boolean retriable){
        // 성공
        if(success){
            // Outbox Status => PUBLISHED, publishedAt => now
            log.info("OutboxEvent Feign 처리 완료. PUBLISHED 처리. OutboxId = {}, EventType = {}", outboxId, eventType);
            outboxService.updateToPublished(outboxId);
        }
        // 실패 Retry, CircuitBreaker Fallback
        else if(retriable){
            // Outbox Status => FAILED, tryCnt++;
            log.error("OutboxEvent Feign 처리 실패. Failed 처리. OutboxId = {}, EventType = {}", outboxId, eventType);
            outboxService.updateToFailed(outboxId);
        }
    }

    // 처리할 수 없는 예외 처리 Catch 블록
    private void handleException(Long outboxId, EventType eventType, String errorMessage){
        // Outbox Status => FAILED, tryCnt++;
        log.error("OutboxEvent Feign 처리 실패. 예외 발생. Failed 처리. OutboxId = {}, EventType = {}, errorMessage = {}"
                , outboxId, eventType, errorMessage);
        outboxService.updateToFailed(outboxId);
    }
}
```
</details>


### **7\. KafkaProducer**

Kafka에 메시지를 발행하며 Callback을 사용하여 성공 실패를 처리했다.

-   **성공** : Outbox.Status = `PUBLISHED`
-   **실패** : Outbox.Status = `FAILED`
-   **예외 처리**
    -   **send() 자체 예외** : try-catch로 잡아 Outbox.Status = `FAILED` 
    -   **Callback 중 예외 발생** : Outbox.Status = `FAILED`
-   **Kafka Retry** 
    -   delivery.timeout.ms내에서 재시도 처리
    -   재시도 소진 시 Outbox.Status = `FAILED` 
-   **멱등성 보장**  
    -   `enable.idempotence = true` 설정

`FAILED`, `PENDING`인데 `created_at`이 오래 된 Outbox는 추후 **OutboxScheduler**에 의해 재시도 처리된다.


<details><summary>
<b>KafkaProducer.java</b>

</summary>

``` java
@Component
@RequiredArgsConstructor
@Slf4j(topic = "[KafkaMessageProducer]")
public class KafkaMessageProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final OutboxService outboxService;

    public void produceMessage(OutboxEvent event){
        EventType eventType = event.getEventType();
        Long outboxId = event.getOutboxId();
        String payload = event.getPayload();

        // topic 결정
        String topic = eventType.getTopic();

        try{
            // Kafka produce, 결과 callback 처리
            produceEventAndHandleResult(topic, payload, outboxId, eventType);
        }
        // send() 동기 예외 처리
        catch (Exception e){
            handleException(outboxId, eventType, e.getMessage());
        }
    }

    // Kafka produce, 결과 callback 처리
    private void produceEventAndHandleResult(String topic, String payload, Long outboxId, EventType eventType){
        kafkaTemplate.send(topic, payload).whenComplete((result, ex) -> {
            // 이 내부에서 kafka retries 실행 => delivery.timeout.ms 내에서
            // 현재 enable.idempotence = true
            // 성공
            if(ex == null){
                // Outbox Status => PUBLISHED, publishedAt => now
                log.info("OutboxEvent Kafka produce 완료. PUBLISHED 처리. OutboxId = {}, EventType = {}", outboxId, eventType);
                outboxService.updateToPublished(outboxId);
            }
            // 실패 => Kafka Retry 모두 소진 or deliveryTimeout or broker로 전송 과정 예외
            else{
                // Outbox Status => FAILED, tryCnt++;
                log.error("OutboxEvent Kafka produce 실패. Failed 처리. OutboxId = {}, EventType = {}", outboxId, eventType);
                outboxService.updateToFailed(outboxId);
            }
        });
    }

    // send 동기 예외 처리 Catch 블록
    private void handleException(Long outboxId, EventType eventType, String errorMessage){
        log.error("OutboxEvent Kafka produce 실패. 예외 발생. Failed 처리. OutboxId = {}, EventType = {}, errorMessage = {}"
                , outboxId, eventType, errorMessage);
        outboxService.updateToFailed(outboxId);
    }

}
```
</details>



### **8\. KafkaConsumer**

**메시지 수신 후 도메일 로직을 처리하며 `@RetryableTopic`을 사용하여 재시도 및 영구적인 에외는 DLT로 처리한다.**

-   메시지 수신 후 도메인 로직 처리
    -   처리되는 로직은 재시도로 인해 재처리 될 수 있음. 따라서 로직 자체의 멱등성을 보장
-   일시적인 예외, 영구적인 예외 분리 후 `@RetryableTopic`으로 재시도 및 영구적인 예외는 DLT 발행
    -   DLT로 발행된 메시지는 추후 보완 로직 작성, 수동 처리 가능
-   **SAGA(코레오그래피) 적용**
    -   소비 과정에서 도메인 조건 불일치 시 **보상 트랜잭션 메시지** 발행
    -   ex) 결제 결과에 따른 주문 처리 메시지 수신 → 주문 상태 변경 실패로 인한 메시지 수신 → 재고 점유 롤백


<details><summary>
<b>KafkaConsumer.java</b>

</summary>

``` java
@Component
@RequiredArgsConstructor
@Slf4j(topic = "[kafkaMessageConsumer]")
public class KafkaMessageConsumer {

    private final ObjectMapper objectMapper;
    private final OrderApiService orderApiService;

    // Kafka Retry, Dlt 설정
    @RetryableTopic(
            attempts = "4", // 재시도 3회, 총 4번
            backoff = @Backoff(delay = 3000L, multiplier = 2) // 간격 3초 이후 2배씩
    )
    @KafkaListener(
            topics = "${kafka.topics.payment-result}",
            groupId = "${kafka.group-id.order-service-payment-result}",
            containerFactory = "customKafkaListenerContainerFactory")
    public void consumePaymentResult(String eventData){
        try{
            // 1. String 형태의 Json -> 역직렬화
            PaymentResultEventDto paymentResultEventDto = objectMapper.readValue(eventData, PaymentResultEventDto.class);

            // 2. 결제 결과에 따른 order, delivery 상태 변경
            orderApiService.updateOrderAndDelivery(paymentResultEventDto);
            log.info("주문 상태 변경 처리 완료. orderId = {}", paymentResultEventDto.getOrderId());
        }
        catch (JsonProcessingException e){
            log.error("JSON 역직렬화 예외 발생", e);
            throw new RuntimeException("JSON 처리 오류로 재시도");
        }
    }

    @DltHandler
    public void handleDlt(String eventData){
        log.error("메시지 처리 재시도 모두 실패. DLT로 이동된 메시지 = {}", eventData);
    }
}
```
</details>


<details><summary>
<b>Saga 패턴 예시</b>

</summary>

``` java
@Transactional
    public OrderUpdateResponseDto updateOrderAndDelivery(PaymentResultEventDto eventDto) {
        // 1. order 조회 (delivery fetch join) 및 검증
        Order order = getOrderWithDeliveryAndValidate(eventDto);

        // 2. 결제 결과 기반 order, delivery 상태 변경
        // 결제 성공 처리
        if (eventDto.isSuccess()) {
            order.updateToPaymentSuccess(eventDto.getPaidAt());
            log.info("결제 성공에 다른 주문 상태 변경 완료. orderId = {}, 재고 최종 반영 이벤트 발행", order.getId());
            // outbox 생성, 재고 확정 처리
            Outbox outbox = saveOutbox(order, OutboxDeliveryMethod.KAFKA, true);
            // 이벤트 발행
            eventPublisher.publishEvent(new OutboxEvent(outbox));
        }
        // 결제 실패 처리
        else {
            order.updateToPaymentFailed();
            log.info("결제 실패에 다른 주문 상태 변경 완료. orderId = {}, 재고 최종 반영 이벤트 발행", order.getId());
            // outbox 생성, 점유테이블 롤백(보상 트랜잭션)
            Outbox outbox = saveOutbox(order, OutboxDeliveryMethod.KAFKA, false);
            // 이벤트 발행
            eventPublisher.publishEvent(new OutboxEvent(outbox));
        }

        // 3. 응답 Dto 반환
        return new OrderUpdateResponseDto(true);
    }
```
</details>


### **9\. OutboxScheduler**

`FAILED`, 혹은 Kafka에 메시지를 정상 발행 됐지만 status 변경 트랜잭션의 문제로 `PNEDING` 상태인 Outbox에 대해서 재처리를 해줘야한다. 

이러한 작업은 OutboxScheduler에서 재처리하며 재시도 횟수를 초과한다면 `ABORTED`로 변경하여 추후 수동 처리를 하고자 하다.


<details><summary>
<b>OutboxScheduler.java</b>

</summary>

``` java
@Component
@RequiredArgsConstructor
@Slf4j(topic = "[OutboxScheduler]")
public class OutboxScheduler {
    private final OutboxRepository outboxRepository;
    private final OutboxService outboxService;
    private final KafkaMessageProducer kafkaMessageProducer;
    private final ExternalServiceInvoker externalServiceInvoker;

    private static final int MAX_RETRY_COUNT = 6;
    private static final int PENDING_TIMEOUT_MINUTES = 5;

    @Scheduled(fixedDelay = 3_0000) // 30초 주기
    @SchedulerLock(
            name = "OutboxScheduler",
            lockAtMostFor = "10s",
            lockAtLeastFor = "3s")
    public void publishOutbox(){
        // 1. Outbox.Status = FAILED, PENDING(PENDING_TIME_OUT 지난) 조회
        LocalDateTime cutOffTime = LocalDateTime.now().minusMinutes(PENDING_TIMEOUT_MINUTES);
        List<Outbox> foundOutboxes =
                outboxRepository.findByOutboxStatusInAndCreatedAtBefore(
                        List.of(OutboxStatus.FAILED, OutboxStatus.PENDING), cutOffTime
                );

        // 2. 처리해야할 Outbox 존재하지 않으면 return
        if(foundOutboxes.isEmpty()) return;

        // 3. Outbox 처리
        log.info("스케줄러에 의한 재시도 할 OutboxEvent {} 건 조회 완료.", foundOutboxes.size());
        for (Outbox outbox : foundOutboxes) {
            //  Propagation.REQUIRES_NEW 트랜잭션으로 Outbox.Status = IN_PROGRESS 변경
            outboxService.updateToInProgress(outbox.getId());

            // retry 횟수 넘은 Outbox 처리
            boolean isAborted = handleOverThanRetryCount(outbox);

            // retry 횟수 넘지 않으면 재시도 처리
            OutboxDeliveryMethod deliveryMethod = outbox.getDeliveryMethod();
            if(!isAborted){
                // Feign
                if(deliveryMethod.equals(OutboxDeliveryMethod.FEIGN)){
                    //ExternalServiceInvoker 로 처리 요청
                    externalServiceInvoker.invokeFeignService(new OutboxEvent(outbox));
                }
                // Kafka
                else if(deliveryMethod.equals(OutboxDeliveryMethod.KAFKA)){
                    // KafkaMessageProducer 로 처리 요청
                    kafkaMessageProducer.produceMessage(new OutboxEvent(outbox));
                }
            }
        }
    }

    // retry 횟수 넘은 Outbox 처리
    private boolean handleOverThanRetryCount(Outbox outbox){
        Integer retryCnt = outbox.getTryCount();
        // 최대 재시도 실패
        if(retryCnt >= MAX_RETRY_COUNT){
            // Outbox.Status = ABORTED 변경
            outboxService.updateToAborted(outbox.getId());
            return true;
        }
        return false;
    }
}
```

</details>


## **마무리**

### **개선 후 시스템 흐름도**

<img src="https://github.com/user-attachments/assets/d6e936be-7fa2-42ab-9912-33af0b9bed14" height="100%">

Kafka 도입을 통해 기존 Outbox + FeignClient 기반의 한계점을 극복하고, 진정한 이벤트 기반 아키텍처로 전환할 수 있었다.

Kafka와 Saga 패턴 도입을 통해 기존 Outbox + FeignClient 기반 아키텍처의 한계점을 극복하고, 새로운 아키텍처는 진정한 **이벤트 기반 통신**을 구현하여 시스템의 안정성을 확보했다. 또한 분산 트랜잭션의 일관성 및 장애 복구 능력을 강화했으며 이로 인해 MS간의 결합도를 낮추고, 더욱 유여하고 안정적인 MSA환경을 구축할 수 있었다.