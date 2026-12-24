package com.taskforge.management;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.taskforge.core.Job;
import org.hibernate.type.format.jackson.JacksonJsonFormatMapper;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.orm.jpa.HibernatePropertiesCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

@EntityScan(basePackageClasses = Job.class)
@EnableJpaRepositories(basePackageClasses = Job.class)
@SpringBootApplication
public class JobManagementApplication {
    @Bean
    HibernatePropertiesCustomizer jsonMapping(ObjectMapper mapper) {
        var json = mapper.copy().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
        return properties -> properties.put("hibernate.type.json_format_mapper", new JacksonJsonFormatMapper(json));
    }

    public static void main(String[] args) {
        SpringApplication.run(JobManagementApplication.class, args);
    }
}
