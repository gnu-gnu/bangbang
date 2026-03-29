package com.gnu.bangbang.s3stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import static org.junit.jupiter.api.Assertions.*;

class AutoMQControllerClientTest {

    @Test
    @EnabledIfEnvironmentVariable(named = "RUN_E2E_TESTS", matches = "true")
    void prepareObject_shouldReturnObjectId() throws Exception {
        try (AutoMQControllerClient client = new AutoMQControllerClient("localhost:19092", 19093)) {
            long objectId1 = client.prepareObject(0, 1, 3600000);
            long objectId2 = client.prepareObject(0, 1, 3600000);
            System.out.println("Prepared objectId1: " + objectId1);
            System.out.println("Prepared objectId2: " + objectId2);
            assertTrue(objectId1 >= 0);
            assertTrue(objectId2 > objectId1, "Second objectId should be greater");
        }
    }
}
