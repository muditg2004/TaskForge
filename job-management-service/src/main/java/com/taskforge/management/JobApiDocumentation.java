package com.taskforge.management;

import io.swagger.v3.oas.models.media.Content;
import io.swagger.v3.oas.models.media.IntegerSchema;
import io.swagger.v3.oas.models.media.MediaType;
import io.swagger.v3.oas.models.media.ObjectSchema;
import io.swagger.v3.oas.models.media.StringSchema;
import io.swagger.v3.oas.models.media.Schema;
import io.swagger.v3.oas.models.responses.ApiResponse;
import org.springdoc.core.customizers.OpenApiCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Set;

@Configuration(proxyBeanMethods = false)
class JobApiDocumentation {
    @Bean
    OpenApiCustomizer jobContracts() {
        return api -> {
            var schemas = api.getComponents().getSchemas();
            for (String name : Set.of("SubmitJobRequest", "JobResponse")) {
                var schema = schemas.get(name);
                if (schema == null) continue;
                // Jackson's JsonNode has no fixed Java properties for springdoc to infer.
                Schema<?> payload = (Schema<?>) schema.getProperties().get("payload");
                payload.setType("object");
                payload.setTypes(Set.of("object"));
                payload.set$ref(null);
                if (name.equals("SubmitJobRequest")) {
                    var schedule = (Schema<?>) schema.getProperties().get("scheduledAt");
                    schedule.setTypes(Set.of("string", "null"));
                }
            }
            var problem = new ObjectSchema()
                    .addProperty("type", new StringSchema())
                    .addProperty("title", new StringSchema())
                    .addProperty("status", new IntegerSchema())
                    .addProperty("detail", new StringSchema())
                    .addProperty("instance", new StringSchema())
                    .addProperty("code", new StringSchema());
            api.getPaths().forEach((path, item) -> {
                if (!path.startsWith("/api/v1/jobs")) return;
                item.readOperations().forEach(operation -> {
                    var responses = operation.getResponses();
                    responses.putIfAbsent("400", new ApiResponse().description("Invalid input"));
                    responses.putIfAbsent("500", new ApiResponse().description("Internal failure"));
                    responses.forEach((code, response) -> {
                        if (code.startsWith("4") || code.startsWith("5")) {
                            response.setContent(new Content().addMediaType("application/problem+json",
                                    new MediaType().schema(problem)));
                        }
                    });
                });
            });
        };
    }
}
