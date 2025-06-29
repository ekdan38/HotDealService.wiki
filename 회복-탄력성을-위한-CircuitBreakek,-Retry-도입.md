## **1. 회복 탄력성의 필요성**
- MSA 구조에서는 서비스간 호출에서 특정 서비스의 장애가 **다른 서비스로 전파 될 위험이 존재**
- ex) 주문 요청시 재고 점유를 처리하는 HotDealService가 응답하지 않으면 OrderService도 정삭 동작 불가
- 따라서 아래와 같은 기능이 필요
  -  장애 전파를 차단하고 빠르게 복구할 수 있는 구조 필요
  - 재시도를 통해 일시적인 오류 해결
***
## **2. 해결 방법** 
**Resilience4J의 CiurcuitBreaker, Retry 를 사용하여 회복 탄력성 적용**

### **CircuitBreaker란?**
호출 실패율이 일정 수준을 초과하면 회로 차단(OPEN) 시켜 **장애 전파 차단**

**동작 흐름**

-   CLOSED 
    -   서비스 정상 호출 중
-   OPEN 
    -   일정 실패율 초과
    -   해당 서비스의 호출 차단
-   HALF\_OPEN
    -   일정 시간 후 요청을 처리하며 정상 여부 확인
    -   성공 -> CLOSED
    -   실패 -> OPEN 유지

### **Retry란?**
서비스간 호출에서 실패가 발생했을때 **정해진 횟수와 간격으로 다시 시도**

**CircuitBreaker, Retry 모두 FallbackMethod를 통해 커스텀 한 응답 가능**

### **주의점** 

기본 동작 순서는 CircuitBreaker -> Retry. 모든 Retry 시도마다 **CircuitBreaker 에 Fail로 기록**
따라서 Retry -> CircuitBreaker 순서로 N번의 Retry 이후 **CircuitBreaker 에 1회 Fail로 기록 필요**

<details>
<summary><b>[Resilience4J 설정]</b></summary>

```
@Configuration
@Slf4j
public class Resilience4JConfig {
    private static final int PRIORITY_1 = -3; // Retry의 우선순위
    private static final int PRIORITY_2 = -4; // CircuitBreaker의 우선순위

    private final CircuitBreakerConfigurationProperties circuitBreakerConfigurationProperties;
    private final RetryConfigurationProperties retryConfigurationProperties;

    public Resilience4JConfig(CircuitBreakerConfigurationProperties circuitBreakerConfigurationProperties,
                                   RetryConfigurationProperties retryConfigurationProperties) {
        this.circuitBreakerConfigurationProperties = circuitBreakerConfigurationProperties;
        this.retryConfigurationProperties = retryConfigurationProperties;
    }
    @PostConstruct
    public void setOrder() {
        circuitBreakerConfigurationProperties.setCircuitBreakerAspectOrder(PRIORITY_2);
        retryConfigurationProperties.setRetryAspectOrder(PRIORITY_1);
    }

    @Bean
    public CircuitBreakerRegistry circuitBreakerRegistry(){
        CircuitBreakerConfig circuitBreakerConfig = CircuitBreakerConfig.custom()
                //  50% 실패 시 OPEN
                .failureRateThreshold(50)
                // OPEN 상태에서 5초 후 HALF_OPEN 으로 전환
                .waitDurationInOpenState(Duration.ofSeconds(5))
                // 카운트 기반의 슬라이딩 윈도우, 20회 호출 기록으로 실패율 계산
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(20)
                // 최소 20건의 호출이 쌓여야 실패율 계산
                .minimumNumberOfCalls(20)
                // HALF_OPEN 상태에서 3건 연속 성공이면 CLOSED 로 전환
                .permittedNumberOfCallsInHalfOpenState(3)
                // 3초 이상 걸린 호출을 느린 호출 로 간주
                .slowCallDurationThreshold(Duration.ofSeconds(3))
                // 느린 호출이 70% 이상이면 실패로 간주
                .slowCallRateThreshold(70)
                // 제외할 예외(errorDecoder 처리)
                .ignoreExceptions(PaymentException.class)
                .build();
        CircuitBreakerRegistry registry = CircuitBreakerRegistry.of(circuitBreakerConfig);
        registry.circuitBreaker("default", circuitBreakerConfig);
        return registry;
    }

    @Bean
    public RetryRegistry retryRegistry() {
        // Retry 설정
        RetryConfig retryConfig = RetryConfig.custom()
                .maxAttempts(3) // 최대 3번 재시도
                .waitDuration(Duration.ofMillis(500)) // 각 재시도 간격
                .retryExceptions(IOException.class, TimeoutException.class, FeignException.class)
                // 재시도 대상 예외
                .ignoreExceptions(PaymentException.class)
                .build();

        // RetryRegistry 생성
        RetryRegistry retryRegistry = RetryRegistry.of(retryConfig);

        // 이벤트 리스너 등록 (Retry 인스턴스마다 이벤트 발생 시 호출)
        retryRegistry.retry("default").getEventPublisher()
                .onRetry(event -> log.warn("[Retry] 재시도 발생: {}, Attempt: {}, Last Throwable: {}",
                        event.getName(),
                        event.getNumberOfRetryAttempts(),
                        event.getLastThrowable() != null ? event.getLastThrowable().getMessage() : "N/A"))
                .onSuccess(event -> log.info("[Retry] 성공: {}, Attempt: {}",
                        event.getName(),
                        event.getNumberOfRetryAttempts()))
                .onError(event -> log.error("[Retry] 실패: {}, Error: {}",
                        event.getName(),
                        event.getLastThrowable() != null ? event.getLastThrowable().getMessage() : "N/A"))
                .onIgnoredError(event -> log.info("[Retry] 무시된 오류: {}, Error: {}",
                        event.getName(),
                        event.getLastThrowable() != null ? event.getLastThrowable().getMessage() : "N/A"));
        retryRegistry.retry("default", retryConfig);
        return retryRegistry;
    }

}
```

</details>

<details>
<summary><b>[CircuitBreaker, Retry, Fallback 적용]</b></summary>

```
    @CircuitBreaker(name = "default", fallbackMethod = "fallBackForCircuitBreakerReserveStock")
    @Retry(name = "default", fallbackMethod = "fallbackForRetryReserveStock")
    public ProductReservationResponseDto reserveStock(ProductReservationRequestDto requestDto) {
        return hotDealServiceClient.reserveStock(requestDto);
    }

    // stock Reserve CircuitBreaker Fallback
    private ProductReservationResponseDto fallBackForCircuitBreakerReserveStock(ProductReservationRequestDto requestDto, Throwable throwable) {
        log.error("[CircuitBreaker Fallback] hotDeal-service 호출 실패. orderId={}, error={}", requestDto.getOrderId(), throwable.getMessage());
        return new ProductReservationResponseDto(true);
    }

    // stock Reserve Retry Fallback
    private ProductReservationResponseDto fallbackForRetryReserveStock(ProductReservationRequestDto requestDto, Throwable throwable) {
        log.error("[RETRY Fallback] hotDeal-service 호출 최종 재시도 실패. orderId={}, error={}", requestDto.getOrderId(), throwable.getMessage());
        return new ProductReservationResponseDto(true);
    }
```

</details>