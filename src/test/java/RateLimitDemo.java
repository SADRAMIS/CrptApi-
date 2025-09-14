import java.util.concurrent.TimeUnit;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.CountDownLatch;

/**
 * Демонстрационный класс для тестирования rate limiting
 */
public class RateLimitDemo {
    
    public static void main(String[] args) {
        try {
            // Создаем API с ограничением 3 запроса в 5 секунд
            CrptApi api = new CrptApi(TimeUnit.SECONDS, 3);
            
            System.out.println("=== Демонстрация Rate Limiting ===");
            System.out.println("Ограничение: 3 запроса в 5 секунд");
            System.out.println("Отправляем 5 запросов подряд...\n");
            
            // Создаем документ для тестирования
            CrptApi.Document document = createTestDocument();
            String signature = "test_signature";
            
            // Отправляем 5 запросов подряд
            for (int i = 1; i <= 5; i++) {
                long startTime = System.currentTimeMillis();
                System.out.print("Запрос " + i + ": ");
                
                try {
                    api.createDocument(document, signature);
                    System.out.println("Успешно отправлен");
                } catch (CrptApi.CrptApiException e) {
                    System.out.println("Ошибка API: " + e.getMessage());
                }
                
                long endTime = System.currentTimeMillis();
                System.out.println("Время выполнения: " + (endTime - startTime) + " мс\n");
            }
            
            System.out.println("\n=== Тест многопоточности ===");
            System.out.println("Отправляем 10 запросов из 3 потоков одновременно...\n");
            
            // Тест многопоточности
            testConcurrency(api, document, signature);
            
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
    
    private static void testConcurrency(CrptApi api, CrptApi.Document document, String signature) 
            throws InterruptedException {
        
        int threadCount = 3;
        int requestsPerThread = 3;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch latch = new CountDownLatch(threadCount);
        
        for (int i = 0; i < threadCount; i++) {
            final int threadId = i + 1;
            executor.submit(() -> {
                try {
                    for (int j = 0; j < requestsPerThread; j++) {
                        long startTime = System.currentTimeMillis();
                        System.out.print("Поток " + threadId + ", запрос " + (j + 1) + ": ");
                        
                        try {
                            api.createDocument(document, signature);
                            System.out.println("Успешно");
                        } catch (CrptApi.CrptApiException e) {
                            System.out.println("Ошибка API: " + e.getMessage());
                        }
                        
                        long endTime = System.currentTimeMillis();
                        System.out.println("Время: " + (endTime - startTime) + " мс");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    latch.countDown();
                }
            });
        }
        
        latch.await();
        executor.shutdown();
        System.out.println("\nВсе потоки завершены");
    }
    
    private static CrptApi.Document createTestDocument() {
        CrptApi.Document document = new CrptApi.Document();
        document.setDocId("TEST_DOC_001");
        document.setDocStatus("NEW");
        document.setDocType("LP_INTRODUCE_GOODS");
        document.setParticipantInn("1234567890");
        document.setOwnerInn("1234567890");
        document.setProducerInn("1234567890");
        document.setProductionDate("2023-12-01");
        document.setProductionType("OWN_PRODUCTION");
        
        CrptApi.Description description = new CrptApi.Description("1234567890");
        document.setDescription(description);
        
        CrptApi.Product product = new CrptApi.Product();
        product.setOwnerInn("1234567890");
        product.setProducerInn("1234567890");
        product.setProductionDate("2023-12-01");
        product.setTnvedCode("1234567890");
        product.setUitCode("01234567890123456789012345");
        
        document.setProducts(new CrptApi.Product[]{product});
        
        return document;
    }
}
