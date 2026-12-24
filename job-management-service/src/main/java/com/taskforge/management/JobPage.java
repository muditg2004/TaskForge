package com.taskforge.management;

import java.util.List;

public record JobPage(List<JobResponse> content, int page, int size, long totalElements, int totalPages) {}
