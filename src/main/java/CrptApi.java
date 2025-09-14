import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Thread-safe класс для работы с API Честного знака с поддержкой ограничения запросов.
 * Реализует rate limiting с использованием sliding window алгоритма.
 */
public class CrptApi {

    private static final String API_URL = "https://ismp.crpt.ru/api/v3/lk/documents/create";

    private final HttpClient httpClient;
    private final ObjectMapper objectMapper;
    private final ReentrantLock rateLimitLock;
    private final AtomicInteger requestCount;
    private final AtomicLong windowStartTime;
    private final int requestLimit;
    private final long windowDurationMillis;

    /**
     * Конструктор с настройкой ограничений запросов
     *
     * @param timeUnit единица времени для ограничения
     * @param requestLimit максимальное количество запросов в указанный период
     */
    public CrptApi(TimeUnit timeUnit, int requestLimit) {
        if (requestLimit <= 0) {
            throw new IllegalArgumentException("Request limit must be positive");
        }
        if (timeUnit == null) {
            throw new IllegalArgumentException("TimeUnit cannot be null");
        }

        this.requestLimit = requestLimit;
        this.windowDurationMillis = timeUnit.toMillis(1);
        this.requestCount = new AtomicInteger(0);
        this.windowStartTime = new AtomicLong(System.currentTimeMillis());
        this.rateLimitLock = new ReentrantLock();

        // Создание HTTP клиента (thread-safe)
        this.httpClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(30))
                .build();

        this.objectMapper = new ObjectMapper();
    }

    /**
     * Создание документа для ввода в оборот товара произведенного в РФ
     *
     * @param document документ для создания
     * @param signature подпись документа
     * @throws CrptApiException при ошибке выполнения запроса
     * @throws InterruptedException при прерывании потока во время ожидания
     */
    public void createDocument(Document document, String signature)
            throws CrptApiException, InterruptedException {

        if (document == null || signature == null) {
            throw new IllegalArgumentException("Document and signature cannot be null");
        }

        // Применение rate limiting
        waitForRateLimit();

        try {
            // Создание запроса
            DocumentRequest request = new DocumentRequest(document, signature);
            String jsonBody = objectMapper.writeValueAsString(request);

            HttpRequest httpRequest = HttpRequest.newBuilder()
                    .uri(URI.create(API_URL))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(jsonBody))
                    .build();

            // Выполнение запроса
            HttpResponse<String> response = httpClient.send(httpRequest,
                    HttpResponse.BodyHandlers.ofString());

            // Обработка ответа
            if (response.statusCode() != 200) {
                throw new CrptApiException("API request failed with status: " +
                        response.statusCode() + ", body: " + response.body());
            }

        } catch (CrptApiException e) {
            throw e;
        } catch (Exception e) {
            throw new CrptApiException("Error creating document: " + e.getMessage(), e);
        }
    }

    /**
     * Ожидание доступности слота для выполнения запроса (rate limiting)
     * Блокирует поток до тех пор, пока не освободится слот в текущем окне времени
     */
    private void waitForRateLimit() throws InterruptedException {
        rateLimitLock.lock();
        try {
            long currentTime = System.currentTimeMillis();
            long windowStart = windowStartTime.get();
            
            // Если прошло больше времени чем длительность окна, сбрасываем счетчик
            if (currentTime - windowStart >= windowDurationMillis) {
                requestCount.set(0);
                windowStartTime.set(currentTime);
            }
            
            // Если достигли лимита, ждем до начала следующего окна
            while (requestCount.get() >= requestLimit) {
                long timeToWait = windowDurationMillis - (currentTime - windowStartTime.get());
                if (timeToWait > 0) {
                    Thread.sleep(timeToWait);
                }
                currentTime = System.currentTimeMillis();
                windowStart = windowStartTime.get();
                
                // Снова проверяем, не нужно ли сбросить счетчик
                if (currentTime - windowStart >= windowDurationMillis) {
                    requestCount.set(0);
                    windowStartTime.set(currentTime);
                }
            }
            
            // Увеличиваем счетчик запросов
            requestCount.incrementAndGet();
        } finally {
            rateLimitLock.unlock();
        }
    }

    /**
     * Класс документа для ввода в оборот товара произведенного в РФ
     */
    public static class Document {
        @JsonProperty("description")
        private Description description;

        @JsonProperty("doc_id")
        private String docId;

        @JsonProperty("doc_status")
        private String docStatus;

        @JsonProperty("doc_type")
        private String docType;

        @JsonProperty("importRequest")
        private Boolean importRequest;

        @JsonProperty("owner_inn")
        private String ownerInn;

        @JsonProperty("participant_inn")
        private String participantInn;

        @JsonProperty("producer_inn")
        private String producerInn;

        @JsonProperty("production_date")
        private String productionDate;

        @JsonProperty("production_type")
        private String productionType;

        @JsonProperty("products")
        private Product[] products;

        @JsonProperty("reg_date")
        private String regDate;

        @JsonProperty("reg_number")
        private String regNumber;

        // Constructors
        public Document() {}

        public Document(String docId, String docStatus, String docType) {
            this.docId = docId;
            this.docStatus = docStatus;
            this.docType = docType;
        }

        // Getters and Setters
        public Description getDescription() { return description; }
        public void setDescription(Description description) { this.description = description; }

        public String getDocId() { return docId; }
        public void setDocId(String docId) { this.docId = docId; }

        public String getDocStatus() { return docStatus; }
        public void setDocStatus(String docStatus) { this.docStatus = docStatus; }

        public String getDocType() { return docType; }
        public void setDocType(String docType) { this.docType = docType; }

        public Boolean getImportRequest() { return importRequest; }
        public void setImportRequest(Boolean importRequest) { this.importRequest = importRequest; }

        public String getOwnerInn() { return ownerInn; }
        public void setOwnerInn(String ownerInn) { this.ownerInn = ownerInn; }

        public String getParticipantInn() { return participantInn; }
        public void setParticipantInn(String participantInn) { this.participantInn = participantInn; }

        public String getProducerInn() { return producerInn; }
        public void setProducerInn(String producerInn) { this.producerInn = producerInn; }

        public String getProductionDate() { return productionDate; }
        public void setProductionDate(String productionDate) { this.productionDate = productionDate; }

        public String getProductionType() { return productionType; }
        public void setProductionType(String productionType) { this.productionType = productionType; }

        public Product[] getProducts() { return products; }
        public void setProducts(Product[] products) { this.products = products; }

        public String getRegDate() { return regDate; }
        public void setRegDate(String regDate) { this.regDate = regDate; }

        public String getRegNumber() { return regNumber; }
        public void setRegNumber(String regNumber) { this.regNumber = regNumber; }
    }

    /**
     * Описание документа
     */
    public static class Description {
        @JsonProperty("participantInn")
        private String participantInn;

        public Description() {}

        public Description(String participantInn) {
            this.participantInn = participantInn;
        }

        public String getParticipantInn() { return participantInn; }
        public void setParticipantInn(String participantInn) { this.participantInn = participantInn; }
    }

    /**
     * Продукт в документе
     */
    public static class Product {
        @JsonProperty("certificate_document")
        private String certificateDocument;

        @JsonProperty("certificate_document_date")
        private String certificateDocumentDate;

        @JsonProperty("certificate_document_number")
        private String certificateDocumentNumber;

        @JsonProperty("owner_inn")
        private String ownerInn;

        @JsonProperty("producer_inn")
        private String producerInn;

        @JsonProperty("production_date")
        private String productionDate;

        @JsonProperty("tnved_code")
        private String tnvedCode;

        @JsonProperty("uit_code")
        private String uitCode;

        @JsonProperty("uitu_code")
        private String uituCode;

        public Product() {}

        // Getters and Setters
        public String getCertificateDocument() { return certificateDocument; }
        public void setCertificateDocument(String certificateDocument) {
            this.certificateDocument = certificateDocument;
        }

        public String getCertificateDocumentDate() { return certificateDocumentDate; }
        public void setCertificateDocumentDate(String certificateDocumentDate) {
            this.certificateDocumentDate = certificateDocumentDate;
        }

        public String getCertificateDocumentNumber() { return certificateDocumentNumber; }
        public void setCertificateDocumentNumber(String certificateDocumentNumber) {
            this.certificateDocumentNumber = certificateDocumentNumber;
        }

        public String getOwnerInn() { return ownerInn; }
        public void setOwnerInn(String ownerInn) { this.ownerInn = ownerInn; }

        public String getProducerInn() { return producerInn; }
        public void setProducerInn(String producerInn) { this.producerInn = producerInn; }

        public String getProductionDate() { return productionDate; }
        public void setProductionDate(String productionDate) { this.productionDate = productionDate; }

        public String getTnvedCode() { return tnvedCode; }
        public void setTnvedCode(String tnvedCode) { this.tnvedCode = tnvedCode; }

        public String getUitCode() { return uitCode; }
        public void setUitCode(String uitCode) { this.uitCode = uitCode; }

        public String getUituCode() { return uituCode; }
        public void setUituCode(String uituCode) { this.uituCode = uituCode; }
    }

    /**
     * Внутренний класс для оборачивания запроса
     */
    private static class DocumentRequest {
        @JsonProperty("description")
        private Description description;

        @JsonProperty("doc_id")
        private String docId;

        @JsonProperty("doc_status")
        private String docStatus;

        @JsonProperty("doc_type")
        private String docType;

        @JsonProperty("importRequest")
        private Boolean importRequest;

        @JsonProperty("owner_inn")
        private String ownerInn;

        @JsonProperty("participant_inn")
        private String participantInn;

        @JsonProperty("producer_inn")
        private String producerInn;

        @JsonProperty("production_date")
        private String productionDate;

        @JsonProperty("production_type")
        private String productionType;

        @JsonProperty("products")
        private Product[] products;

        @JsonProperty("reg_date")
        private String regDate;

        @JsonProperty("reg_number")
        private String regNumber;

        @JsonProperty("signature")
        private String signature;

        public DocumentRequest(Document document, String signature) {
            this.description = document.getDescription();
            this.docId = document.getDocId();
            this.docStatus = document.getDocStatus();
            this.docType = document.getDocType();
            this.importRequest = document.getImportRequest();
            this.ownerInn = document.getOwnerInn();
            this.participantInn = document.getParticipantInn();
            this.producerInn = document.getProducerInn();
            this.productionDate = document.getProductionDate();
            this.productionType = document.getProductionType();
            this.products = document.getProducts();
            this.regDate = document.getRegDate();
            this.regNumber = document.getRegNumber();
            this.signature = signature;
        }

        // Getters для Jackson
        public Description getDescription() { return description; }
        public String getDocId() { return docId; }
        public String getDocStatus() { return docStatus; }
        public String getDocType() { return docType; }
        public Boolean getImportRequest() { return importRequest; }
        public String getOwnerInn() { return ownerInn; }
        public String getParticipantInn() { return participantInn; }
        public String getProducerInn() { return producerInn; }
        public String getProductionDate() { return productionDate; }
        public String getProductionType() { return productionType; }
        public Product[] getProducts() { return products; }
        public String getRegDate() { return regDate; }
        public String getRegNumber() { return regNumber; }
        public String getSignature() { return signature; }
    }

    /**
     * Исключение для ошибок работы с API
     */
    public static class CrptApiException extends Exception {
        public CrptApiException(String message) {
            super(message);
        }

        public CrptApiException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    // Пример использования
    public static void main(String[] args) {
        try {
            // Создание API с ограничением 10 запросов в минуту
            CrptApi api = new CrptApi(TimeUnit.MINUTES, 10);

            // Создание документа
            Document document = new Document();
            document.setDocId("DOC_001");
            document.setDocStatus("NEW");
            document.setDocType("LP_INTRODUCE_GOODS");
            document.setParticipantInn("1234567890");
            document.setOwnerInn("1234567890");
            document.setProducerInn("1234567890");
            document.setProductionDate("2023-12-01");
            document.setProductionType("OWN_PRODUCTION");

            // Создание описания
            Description description = new Description("1234567890");
            document.setDescription(description);

            // Создание продукта
            Product product = new Product();
            product.setOwnerInn("1234567890");
            product.setProducerInn("1234567890");
            product.setProductionDate("2023-12-01");
            product.setTnvedCode("1234567890");
            product.setUitCode("01234567890123456789012345");

            document.setProducts(new Product[]{product});

            String signature = "example_signature";

            // Отправка документа
            api.createDocument(document, signature);
            System.out.println("Document created successfully");

        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}