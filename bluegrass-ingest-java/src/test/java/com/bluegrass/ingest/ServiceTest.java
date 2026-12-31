package com.bluegrass.ingest;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
class ServiceTest {
    @Autowired
    MockMvc mvc;

    @Test
    void healthAndReady() throws Exception {
        mvc.perform(get("/healthz")).andExpect(status().isOk());
        mvc.perform(get("/readyz")).andExpect(status().isOk());
    }

    @Test
    void idempotentIngestSuppressionAndClaimClosure() throws Exception {
        String tenant = "bluegrass_test";
        String payload = """
            {
              "snapshot_date": "2026-12-23",
              "data": [
                {"mbr_id":"SYN-T-1","first_name":"A","last_name":"B","care_manager":"Ito M.","risk_level":"Very High","phone":"(612) 555-0101","open_gaps":["GSD","EED"],"outreach_opt_out":"0","enrollment_status":"active"},
                {"mbr_id":"SYN-T-2","first_name":"C","last_name":"D","care_manager":"Ito M.","risk_level":"Very High","phone":"(612) 555-0102","open_gaps":["GSD"],"outreach_opt_out":"yes","enrollment_status":"active"},
                {"mbr_id":"SYN-T-3","first_name":"E","last_name":"F","care_manager":"Ito M.","risk_level":"Very High","phone":"(612) 555-0103","open_gaps":["GSD"],"outreach_opt_out":"N","enrollment_status":"deceased"}
              ]
            }
            """;

        mvc.perform(post("/v1/ingest/members").header("X-Tenant-Id", tenant).contentType(MediaType.APPLICATION_JSON).content(payload))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.applied").value(3));

        mvc.perform(post("/v1/ingest/members").header("X-Tenant-Id", tenant).contentType(MediaType.APPLICATION_JSON).content(payload))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.applied").value(0))
                .andExpect(jsonPath("$.duplicates").value(3));

        mvc.perform(get("/v1/worklist").header("X-Tenant-Id", tenant).param("care_manager", "Ito M."))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.count").value(1))
                .andExpect(jsonPath("$.items[0].mbr_id").value("SYN-T-1"));

        String claims = """
            {"data":[{"mbr_id":"SYN-T-1","code":"GSD","service_date":"2026-12-26","received_date":"2026-12-29","note":"closes_gap"}]}
            """;
        mvc.perform(post("/v1/ingest/claims").header("X-Tenant-Id", tenant).contentType(MediaType.APPLICATION_JSON).content(claims))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.gaps_closed").value(1));
    }
}