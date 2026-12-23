package com.linkedin.openhouse.housetables.controller;

import com.linkedin.openhouse.common.exception.AlreadyExistsException;
import com.linkedin.openhouse.common.exception.EntityConcurrentModificationException;
import com.linkedin.openhouse.common.exception.RequestValidationFailureException;
import com.linkedin.openhouse.common.exception.checked.NotFoundException;
import com.linkedin.openhouse.housetables.api.handler.NamespacesApiHandler;
import com.linkedin.openhouse.housetables.api.spec.request.CreateNamespaceRequestBody;
import com.linkedin.openhouse.housetables.api.spec.request.UpdateNamespaceRequestBody;
import com.linkedin.openhouse.housetables.api.spec.response.NamespaceErrorResponse;
import com.linkedin.openhouse.housetables.api.spec.response.NamespaceMetadataResponse;
import com.linkedin.openhouse.housetables.model.InvalidNamespaceDocumentException;
import io.swagger.v3.oas.annotations.Hidden;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import javax.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.core.AuthenticationException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping(value = "/hts/namespaces", produces = "application/json")
@ApiResponses({
  @ApiResponse(
      responseCode = "500",
      description = "Namespace metadata operation failed.",
      content = @Content(schema = @Schema(implementation = NamespaceErrorResponse.class)))
})
public class NamespacesController {
  private final NamespacesApiHandler namespacesApiHandler;

  public NamespacesController(NamespacesApiHandler namespacesApiHandler) {
    this.namespacesApiHandler = namespacesApiHandler;
  }

  @Operation(
      operationId = "createNamespace",
      tags = "Namespace",
      summary = "Create namespace metadata.")
  @ApiResponses({
    @ApiResponse(responseCode = "201", description = "Namespace metadata created."),
    @ApiResponse(
        responseCode = "400",
        description = "Request body could not be decoded.",
        content = @Content(schema = @Schema(implementation = NamespaceErrorResponse.class))),
    @ApiResponse(
        responseCode = "409",
        description = "Namespace name already exists.",
        content = @Content(schema = @Schema(implementation = NamespaceErrorResponse.class)))
  })
  @PostMapping(consumes = "application/json")
  public ResponseEntity<NamespaceMetadataResponse> createNamespace(
      @RequestBody CreateNamespaceRequestBody request)
      throws AlreadyExistsException, RequestValidationFailureException {
    com.linkedin.openhouse.common.api.spec.ApiResponse<NamespaceMetadataResponse> response =
        namespacesApiHandler.createNamespace(request);
    return new ResponseEntity<>(
        response.getResponseBody(), response.getHttpHeaders(), response.getHttpStatus());
  }

  @Operation(operationId = "getNamespace", tags = "Namespace", summary = "Get namespace metadata.")
  @ApiResponses({
    @ApiResponse(responseCode = "200", description = "Namespace metadata loaded."),
    @ApiResponse(
        responseCode = "404",
        description = "Namespace metadata was not found.",
        content = @Content(schema = @Schema(implementation = NamespaceErrorResponse.class)))
  })
  @GetMapping("/{namespaceName}")
  public ResponseEntity<NamespaceMetadataResponse> getNamespace(
      @PathVariable("namespaceName") String namespaceName) throws NotFoundException {
    com.linkedin.openhouse.common.api.spec.ApiResponse<NamespaceMetadataResponse> response =
        namespacesApiHandler.getNamespace(namespaceName);
    return new ResponseEntity<>(
        response.getResponseBody(), response.getHttpHeaders(), response.getHttpStatus());
  }

  @Operation(
      operationId = "deleteNamespace",
      tags = "Namespace",
      summary = "Delete namespace metadata and its properties. Table rows remain unchanged.")
  @ApiResponses({
    @ApiResponse(
        responseCode = "204",
        description = "Namespace metadata deleted.",
        content = @Content),
    @ApiResponse(
        responseCode = "404",
        description = "Namespace metadata was not found.",
        content = @Content(schema = @Schema(implementation = NamespaceErrorResponse.class))),
    @ApiResponse(
        responseCode = "409",
        description = "Namespace was concurrently modified.",
        content = @Content(schema = @Schema(implementation = NamespaceErrorResponse.class)))
  })
  @DeleteMapping("/{namespaceName}")
  public ResponseEntity<Void> deleteNamespace(@PathVariable("namespaceName") String namespaceName)
      throws EntityConcurrentModificationException, NotFoundException {
    com.linkedin.openhouse.common.api.spec.ApiResponse<Void> response =
        namespacesApiHandler.deleteNamespace(namespaceName);
    return new ResponseEntity<>(
        response.getResponseBody(), response.getHttpHeaders(), response.getHttpStatus());
  }

  @Operation(
      operationId = "updateNamespace",
      tags = "Namespace",
      summary = "Replace a namespace document at its current revision.")
  @ApiResponses({
    @ApiResponse(responseCode = "200", description = "Namespace properties updated."),
    @ApiResponse(
        responseCode = "400",
        description = "Request body or namespace document is invalid.",
        content = @Content(schema = @Schema(implementation = NamespaceErrorResponse.class))),
    @ApiResponse(
        responseCode = "404",
        description = "Namespace metadata was not found.",
        content = @Content(schema = @Schema(implementation = NamespaceErrorResponse.class))),
    @ApiResponse(
        responseCode = "409",
        description = "Namespace was concurrently modified.",
        content = @Content(schema = @Schema(implementation = NamespaceErrorResponse.class)))
  })
  @PutMapping(value = "/{namespaceName}", consumes = "application/json")
  public ResponseEntity<NamespaceMetadataResponse> updateNamespace(
      @PathVariable("namespaceName") String namespaceName,
      @Valid @RequestBody UpdateNamespaceRequestBody request)
      throws EntityConcurrentModificationException, NotFoundException,
          RequestValidationFailureException {
    com.linkedin.openhouse.common.api.spec.ApiResponse<NamespaceMetadataResponse> response =
        namespacesApiHandler.updateNamespace(namespaceName, request);
    return new ResponseEntity<>(
        response.getResponseBody(), response.getHttpHeaders(), response.getHttpStatus());
  }

  @Hidden
  @ExceptionHandler(NotFoundException.class)
  public ResponseEntity<NamespaceErrorResponse> handleNamespaceNotFound(
      NotFoundException exception) {
    return renderFailure(
        HttpStatus.NOT_FOUND, "NotFoundException", "Namespace metadata does not exist.");
  }

  @Hidden
  @ExceptionHandler(AlreadyExistsException.class)
  public ResponseEntity<NamespaceErrorResponse> handleNamespaceDuplicate() {
    return renderFailure(
        HttpStatus.CONFLICT, "AlreadyExistsException", "Namespace name already exists.");
  }

  @Hidden
  @ExceptionHandler(EntityConcurrentModificationException.class)
  public ResponseEntity<NamespaceErrorResponse> handleConcurrentModification() {
    return renderFailure(
        HttpStatus.CONFLICT, "CommitFailedException", "Namespace was concurrently modified.");
  }

  @Hidden
  @ExceptionHandler(RequestValidationFailureException.class)
  public ResponseEntity<NamespaceErrorResponse> handleRequestValidationFailure(
      RequestValidationFailureException exception) {
    return renderFailure(HttpStatus.BAD_REQUEST, "InvalidRequestException", exception.getMessage());
  }

  @Hidden
  @ExceptionHandler(InvalidNamespaceDocumentException.class)
  public ResponseEntity<NamespaceErrorResponse> handleInvalidDocument() {
    return renderFailure(
        HttpStatus.BAD_REQUEST, "InvalidRequestException", "Invalid namespace document.");
  }

  @Hidden
  @ExceptionHandler({HttpMessageNotReadableException.class, MethodArgumentNotValidException.class})
  public ResponseEntity<NamespaceErrorResponse> handleInvalidRequestBody() {
    return renderFailure(
        HttpStatus.BAD_REQUEST, "InvalidRequestException", "Invalid namespace request.");
  }

  @Hidden
  @ExceptionHandler(AuthenticationException.class)
  public ResponseEntity<NamespaceErrorResponse> handleAuthenticationRequired() {
    return renderFailure(
        HttpStatus.UNAUTHORIZED, "AuthenticationRequiredException", "Authentication required.");
  }

  @Hidden
  @ExceptionHandler(AccessDeniedException.class)
  public ResponseEntity<NamespaceErrorResponse> handlePermissionDenied() {
    return renderFailure(HttpStatus.FORBIDDEN, "PermissionDeniedException", "Access denied.");
  }

  @Hidden
  @ExceptionHandler(RuntimeException.class)
  public ResponseEntity<NamespaceErrorResponse> handleNamespaceFailure() {
    return renderFailure(
        HttpStatus.INTERNAL_SERVER_ERROR,
        "NamespaceException",
        "Namespace metadata operation failed.");
  }

  private ResponseEntity<NamespaceErrorResponse> renderFailure(
      HttpStatus status, String type, String message) {
    return ResponseEntity.status(status)
        .body(new NamespaceErrorResponse(status, status.getReasonPhrase(), message, type));
  }
}
