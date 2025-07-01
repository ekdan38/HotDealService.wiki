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
<summary><b>[Resilience4J 설정.yml]</b></summary>

```
resilience4j:
  circuitbreaker:
    instances:
      custom:
        base-config: default
    circuit-breaker-aspect-order: 1

    configs:
      default:
        failure-rate-threshold: 70
        wait-duration-in-open-state:
          seconds: 5
        sliding-window-type: count_based
        sliding-window-size: 10
        minimum-number-of-calls: 50
        permitted-number-of-calls-in-half-open-state: 5
        slow-call-duration-threshold:
          seconds: 3
        slow-call-rate-threshold: 70
        ignore-exceptions:
          - com.hong.common.exception.custom.OrderException

  retry:
    instances:
      custom:
        base-config: default
    retry-aspect-order: 2

    configs:
      default:
        max-attempts: 3
        wait-duration: 500ms
        retry-exceptions:
          - java.io.IOException
          - java.util.concurrent.TimeoutException
          - feign.FeignException
        ignore-exceptions:
          - com.hong.common.exception.custom.OrderException
```

</details>

<details>
<summary><b>[CircuitBreaker, Retry, Fallback 적용]</b></summary>

```
    @Retry(name = "custom", fallbackMethod = "fallbackForRetryReserveStock")
    @CircuitBreaker(name = "custom", fallbackMethod = "fallBackForCircuitBreakerReserveStock")
    public ProductReservationResponseDto reserveStock(ProductReservationRequestDto requestDto) {
        return hotDealServiceClient.reserveStock(requestDto);
    }

    // stock Reserve CircuitBreaker Fallback
    private ProductReservationResponseDto fallBackForCircuitBreakerReserveStock(ProductReservationRequestDto requestDto, Throwable throwable) {
        log.error("[CircuitBreaker Fallback] hotDeal-service 호출 실패. orderId={}, error={}", requestDto.getOrderId(), throwable.getMessage());
        if(throwable instanceof OrderException) throw (OrderException) throwable;
        return new ProductReservationResponseDto(true);
    }

    // stock Reserve Retry Fallback
    private ProductReservationResponseDto fallbackForRetryReserveStock(ProductReservationRequestDto requestDto, Throwable throwable) {
        log.error("[RETRY Fallback] hotDeal-service 호출 최종 재시도 실패. orderId={}, error={}", requestDto.getOrderId(), throwable.getMessage());
        throw new OrderException(ErrorCode.ORDER_HOTDEAL_SERVICE_FAILED, throwable.getMessage());
    }
```

</details>

***
## **3. 적용 사례**

상품 주문시, OrderService -> HotDealService로 FeignClient 요청으로 재고 점유 요청을 보낸다.
비지니스 로직적인 예외가 생겼을때 해당 예외를 응답한다.
ex) 재고 부족

이러한 400번대 예외들은 호출한 서비스에서 해당 응답을 그대로 처리하도록 하길 원했다.
따라서, 400번대 예외들은 FeignErrorDecoder 에서 OrderException을 터트리고, 위 설정에서 보다싶이 Retry, CircuitBreaker 에 제외 시켰다. 하지만 제외 시켜도 fallback 메서드는 무조건 타기에 Retry에서 O


재고 점유 요청의 경우 재고가 부족하면 재고 부족 예외 응답을 한다.


