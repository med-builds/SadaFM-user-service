package com.sadafm.userservice.learning.web;

import com.sadafm.userservice.learning.dto.NotebookEntryRequest;
import com.sadafm.userservice.learning.dto.NotebookEntryResponse;
import com.sadafm.userservice.learning.service.NotebookService;
import com.sadafm.userservice.shared.security.CurrentUser;
import io.micronaut.http.HttpHeaders;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.annotation.Body;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Delete;
import io.micronaut.http.annotation.Get;
import io.micronaut.http.annotation.PathVariable;
import io.micronaut.http.annotation.Post;
import io.micronaut.http.annotation.Put;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.ExecuteOn;
import io.micronaut.security.annotation.Secured;
import io.micronaut.security.rules.SecurityRule;
import io.micronaut.validation.Validated;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import lombok.RequiredArgsConstructor;

import java.util.List;
import java.util.UUID;

@Controller("/api/v1/users/me/notebook")
@Secured(SecurityRule.IS_AUTHENTICATED)
@ExecuteOn(TaskExecutors.VIRTUAL)
@Validated
@RequiredArgsConstructor
class NotebookController {
    private final NotebookService notebook;

    @Get
    HttpResponse<List<NotebookEntryResponse>> list(@CurrentUser UUID userId) {
        return privateResponse(notebook.list(userId));
    }

    @Put("/{entryId}")
    HttpResponse<NotebookEntryResponse> upsert(@CurrentUser UUID userId,
                                               @PathVariable @NotBlank @Size(max = 120) @Pattern(regexp = "[A-Za-z0-9_-]+") String entryId,
                                               @Body @Valid NotebookEntryRequest request) {
        return privateResponse(notebook.upsert(userId, entryId, request));
    }

    @Post("/{entryId}/review")
    HttpResponse<NotebookEntryResponse> review(@CurrentUser UUID userId,
                                               @PathVariable @NotBlank @Size(max = 120) @Pattern(regexp = "[A-Za-z0-9_-]+") String entryId) {
        return privateResponse(notebook.review(userId, entryId));
    }

    @Delete("/{entryId}")
    HttpResponse<?> delete(@CurrentUser UUID userId,
                           @PathVariable @NotBlank @Size(max = 120) @Pattern(regexp = "[A-Za-z0-9_-]+") String entryId) {
        notebook.delete(userId, entryId);
        return HttpResponse.noContent()
                .header(HttpHeaders.CACHE_CONTROL, "private, no-store")
                .header(HttpHeaders.VARY, HttpHeaders.AUTHORIZATION);
    }

    private static <T> HttpResponse<T> privateResponse(T value) {
        return HttpResponse.ok(value)
                .header(HttpHeaders.CACHE_CONTROL, "private, no-store")
                .header(HttpHeaders.VARY, HttpHeaders.AUTHORIZATION);
    }
}
