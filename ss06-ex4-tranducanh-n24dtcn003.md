# SS06 - Bai 4: Thuc hanh Tich hop API Van chuyen Bat dong bo (Technical Learning Prompts)

## Noi dung Prompt hoc tap kien thuc ky thuat nang cao

```
Ban la mot Senior Java Developer chuyen ve lap trinh Reactive va Spring WebFlux. Toi can hoc va ap dung WebClient (Spring WebFlux) de goi API bat dong bo toi he thong van chuyen doi tac ben thu ba.

=== YEU CAU HOC TAP ===

1. (LEVEL-BASED EXPLANATION): Giai thich co che hoat dong bat dong bo va Non-blocking cua WebClient o 2 cap do:
   - Cap do 1 (Cho nguoi moi): Su dung phep an du trong cuoc song thuc te (nhu dat mon an tai nha hang, hoac nhan vien van phong xu ly cong viec).
   - Cap do 2 (Cho Senior Developer): Su dung thuat ngu chuyen sau (Event Loop, Reactive Streams, Backpressure, Mono/Flux, Scheduler).

2. (COMPARATIVE ANALYSIS): Lap bang so sanh chi tiet giua RestTemplate (Blocking) va WebClient (Non-blocking):
   - Co che su dung Thread
   - Muc tieu thu tai nguyen (RAM, CPU)
   - So luong ket noi toi da khi xu ly 10,000 yeu cau dong thoi
   - Cau hinh timeout va retry
   - Kha nang test

3. (PRACTICAL EXAMPLES): Viet class Java Spring Boot DeliveryIntegrationService su dung WebClient de gui thong tin don hang (POST request) den API van chuyen.
   RANG BUOC KY THUAT:
   - Connection Timeout: 5 giay
   - Read Timeout: 10 giay
   - Co che tu dong Retry 3 lan neu gap loi sap mang hoac Timeout
   - Neu van that bai sau 3 lan retry, nem ngoai le DeliveryException
   - Ghi log bang @Slf4j cho tung buoc retry
   - Su dung ExchangeFilterFunction de log request/response
```

## Minh chung thuc te: Text log phan hoi cua AI

---

**AI:**

## 1. Giai thich da cap do (Level-based Explanation)

### Cap do 1: An du "Nha hang"

Hay tuong tuong mot nha hang banh burger:

- **RestTemplate (Blocking):** Ban la thuc khach, ban goi nhan vien phuc vu (thread), ban dat mon. Nhan vien dung im cho den khi mon an duoc nau xong moi quay lai ban. Trong thoi gian cho, nhan vien khong lam viec khac duoc. Neu co 10,000 thuc khach, can 10,000 nhan vien.

- **WebClient (Non-blocking):** Ban dat mon, nhan vien dua hoa don cho ban va bao "mon se co sau 10 phut". Sau do nhan vien di tiep khach khac. Khi banh chin, chuong reo (callback) va nhan vien mang mon ra cho ban. Mot nhan vien co the phuc vu hang chuc khach cung luc.

### Cap do 2: Thuat ngu chuyen sau

**Event Loop** la mot vong lap don luong (single thread) lien tuc kiem tra hang doi (queue) cac su kien. Thay vi tao thread moi cho moi request, WebClient gui request va dang ky callback. Event Loop tiep tuc xu ly cac request khac. Khi phan hoi tu server ve, Event Loop thuc thi callback tuong ung.

**Reactive Streams** la standard (Reactive Streams Specification) dinh nghia co che xu ly luong du lieu bat dong bo voi Backpressure:
- **Publisher:** Nha san xuat du lieu (goi API va nhan response)
- **Subscriber:** Nha tieu thu du lieu (xu ly response)
- **Subscription:** Ket noi giua Publisher va Subscriber, cho phep Subscriber yeu cau so luong phan tu (request(n))
- **Backpressure:** Co che dieu tiet toc do: Subscriber co the noi "toi chi xu ly duoc 10 response mot luc" -> Publisher se khong gui qua 10

**Mono vs Flux:**
- `Mono<T>`: Dai dien cho 0 hoac 1 phan tu (response cua 1 request)
- `Flux<T>`: Dai dien cho 0 den N phan tu (stream du lieu)

**Scheduler:** Dinh nghia thread pool de thuc thi cac tac vu bat dong bo. Vi du: `Schedulers.boundedElastic()` cho I/O blocking tasks, `Schedulers.parallel()` cho CPU-bound tasks.

## 2. Bang so sanh RestTemplate vs WebClient

| Tieu chi | RestTemplate (Blocking) | WebClient (Non-blocking) |
|---|---|---|
| **Co che Thread** | 1 request = 1 thread (Blocking I/O) | Nhieu request / 1 thread (Event Loop) |
| **So thread cho 10,000 req** | 10,000 threads (can thread pool 10K) | 2-4 threads (Event Loop) |
| **RAM tieu thu** | Cao (~1MB/thread = 10GB cho 10K req) | Thap (~1GB cho ca he thong) |
| **CPU su dung** | Nhieu context switching | It context switching |
| **Cau hinh Timeout** | `setConnectTimeout()` (setter) | `.option(ChannelOption.CONNECT_TIMEOUT_MILLIS)` |
| **Retry** | Tu viet bang vong lap for | `.retryWhen(Retry.backoff(...))` (built-in) |
| **Test** | Kho (can mock HTTP server) | De (StepVerifier, WebTestClient) |
| **Kha nang scale** | Vertical (tang RAM cho nhieu thread) | Horizontal (it thread, nhieu ket noi) |
| **Future/Promise** | ListenableFuture / CompletableFuture | Mono / Flux (Reactive) |

### Vi du cu the voi 10,000 concurrent requests:

| Thong so | RestTemplate | WebClient |
|---|---|---|
| Thread pool mac dinh | 200 (Tomcat) | 2-4 (Event Loop) |
| Requests duoc xu ly | 200 (so con lai cho trong queue) | 10,000 (tat ca cung luc) |
| RAM tieu thu | ~2GB cho thread pool | ~200MB |
| Latency p99 | Tang dan do queueing | On dinh |

## 3. Ma nguon Java Spring Boot DeliveryIntegrationService

### build.gradle (dependencies)

```groovy
implementation 'org.springframework.boot:spring-boot-starter-webflux'
implementation 'io.projectreactor:reactor-core'
implementation 'io.projectreactor.netty:reactor-netty'
```

### application.yml

```yaml
delivery:
  api:
    base-url: ${DELIVERY_API_URL:https://api.ghn.vn/shipping}
    connect-timeout: 5000
    read-timeout: 10000
    retry:
      max-attempts: 3
      initial-backoff: 1000
      max-backoff: 5000
      multiplier: 2
```

### DeliveryIntegrationService.java

```java
package com.speedycart.delivery.service;

import com.speedycart.delivery.exception.DeliveryException;
import com.speedycart.delivery.model.OrderShippingRequest;
import com.speedycart.delivery.model.ShippingResponse;
import io.netty.channel.ChannelOption;
import io.netty.handler.timeout.ReadTimeoutHandler;
import io.netty.handler.timeout.WriteTimeoutHandler;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.ClientRequest;
import org.springframework.web.reactive.function.client.ExchangeFilterFunction;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Mono;
import reactor.netty.http.client.HttpClient;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

@Service
@Slf4j
public class DeliveryIntegrationService {

    private final WebClient webClient;

    @Value("${delivery.api.retry.max-attempts:3}")
    private int maxRetries;

    @Value("${delivery.api.retry.initial-backoff:1000}")
    private long initialBackoffMs;

    @Value("${delivery.api.retry.max-backoff:5000}")
    private long maxBackoffMs;

    public DeliveryIntegrationService(
            @Value("${delivery.api.base-url}") String baseUrl,
            @Value("${delivery.api.connect-timeout:5000}") int connectTimeout,
            @Value("${delivery.api.read-timeout:10000}") int readTimeout) {

        // Cau hinh HttpClient voi timeout
        HttpClient httpClient = HttpClient.create()
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, connectTimeout)
                .doOnConnected(conn -> conn
                        .addHandlerLast(new ReadTimeoutHandler(readTimeout, TimeUnit.MILLISECONDS))
                        .addHandlerLast(new WriteTimeoutHandler(readTimeout, TimeUnit.MILLISECONDS)))
                .compress(true);

        this.webClient = WebClient.builder()
                .baseUrl(baseUrl)
                .clientConnector(new ReactorClientHttpConnector(httpClient))
                .defaultHeader(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
                .defaultHeader("X-API-Key", "${DELIVERY_API_KEY}")
                .filter(logRequest())
                .filter(logResponse())
                .build();

        log.info("DeliveryIntegrationService initialized. Base URL: {}, Connect timeout: {}ms, Read timeout: {}ms",
                baseUrl, connectTimeout, readTimeout);
    }

    /**
     * Gui thong tin don hang sang doi tac van chuyen bat dong bo.
     * Co retry toi da 3 lan neu gap loi mang hoac timeout.
     */
    public Mono<ShippingResponse> sendOrderToShipping(OrderShippingRequest request) {
        log.info("Sending order {} to shipping partner", request.getOrderId());

        return webClient.post()
                .uri("/orders")
                .bodyValue(request)
                .retrieve()
                .bodyToMono(ShippingResponse.class)
                .doOnSubscribe(subscription ->
                        log.debug("Subscribing to delivery API for order: {}", request.getOrderId()))
                .doOnSuccess(response ->
                        log.info("Shipping API SUCCESS for order {}: trackingCode={}",
                                request.getOrderId(), response.getTrackingCode()))
                .doOnError(error ->
                        log.error("Shipping API FAILED for order {}: {}",
                                request.getOrderId(), error.getMessage()))
                .retryWhen(Retry.backoff(maxRetries, Duration.ofMillis(initialBackoffMs))
                        .maxBackoff(Duration.ofMillis(maxBackoffMs))
                        .jitter(0.5)
                        .filter(this::isRetryableException)
                        .doBeforeRetry(retrySignal -> {
                            int attempt = (int) retrySignal.totalRetries() + 1;
                            log.warn("Retry attempt {}/{} for order {} after {}ms",
                                    attempt, maxRetries, request.getOrderId(),
                                    retrySignal.backoff().toMillis());
                        })
                        .onRetryExhaustedThrow((retrySpec, retrySignal) -> {
                            log.error("All {} retry attempts exhausted for order {}",
                                    maxRetries, request.getOrderId());
                            return new DeliveryException("Failed to send order after "
                                    + maxRetries + " retries", retrySignal.failure());
                        }))
                .onErrorResume(DeliveryException.class, Mono::error)
                .onErrorResume(throwable -> {
                    log.error("Unrecoverable error sending order {}: {}", request.getOrderId(),
                            throwable.getMessage());
                    return Mono.error(new DeliveryException(
                            "Unrecoverable error: " + throwable.getMessage(), throwable));
                });
    }

    /**
     * Xac dinh exception nao co the retry.
     * Chi retry cho loi mang (IOException, Timeout) hoac 5xx server error.
     */
    private boolean isRetryableException(Throwable throwable) {
        if (throwable instanceof WebClientResponseException wcre) {
            // 4xx la loi client, khong retry
            if (wcre.getStatusCode().is4xxClientError()) {
                log.warn("Non-retryable client error: {} {}", wcre.getStatusCode(), wcre.getResponseBodyAsString());
                return false;
            }
            // 5xx co the retry (server tam thoi loi)
            return wcre.getStatusCode().is5xxServerError();
        }
        // IOException, Timeout, Connection refused -> retry duoc
        return true;
    }

    /**
     * ExchangeFilterFunction de log request.
     */
    private ExchangeFilterFunction logRequest() {
        return ExchangeFilterFunction.ofRequestProcessor(request -> {
            log.debug(">>> Request: {} {} | Headers: {}",
                    request.method(), request.url(),
                    request.headers().get(HttpHeaders.CONTENT_TYPE));
            return Mono.just(request);
        });
    }

    /**
     * ExchangeFilterFunction de log response.
     */
    private ExchangeFilterFunction logResponse() {
        return ExchangeFilterFunction.ofResponseProcessor(response -> {
            log.debug("<<< Response status: {} from {}", response.statusCode(), response.request().get().url());
            return Mono.just(response);
        });
    }
}
```

### DeliveryException.java

```java
package com.speedycart.delivery.exception;

public class DeliveryException extends RuntimeException {
    public DeliveryException(String message) {
        super(message);
    }
    public DeliveryException(String message, Throwable cause) {
        super(message, cause);
    }
}
```

### Model classes

```java
package com.speedycart.delivery.model;

import lombok.Data;
import lombok.Builder;

@Data
@Builder
public class OrderShippingRequest {
    private String orderId;
    private String customerName;
    private String customerPhone;
    private String shippingAddress;
    private int distanceKm;
    private String note;
}

@Data
@Builder
public class ShippingResponse {
    private String trackingCode;
    private String status;
    private String estimatedDeliveryDate;
}
```
