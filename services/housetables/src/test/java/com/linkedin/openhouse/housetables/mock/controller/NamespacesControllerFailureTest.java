package com.linkedin.openhouse.housetables.mock.controller;

import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import com.linkedin.openhouse.common.api.spec.ApiResponse;
import com.linkedin.openhouse.common.exception.AlreadyExistsException;
import com.linkedin.openhouse.common.exception.checked.NotFoundException;
import com.linkedin.openhouse.housetables.api.handler.NamespacesApiHandler;
import com.linkedin.openhouse.housetables.api.spec.response.NamespaceMetadataResponse;
import com.linkedin.openhouse.housetables.controller.NamespacesController;
import com.linkedin.openhouse.housetables.model.InvalidNamespaceDocumentException;
import java.util.Collections;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.authentication.BadCredentialsException;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class NamespacesControllerFailureTest {
  @ParameterizedTest
  @MethodSource("failures")
  void testFailuresHaveExplicitHttpStatuses(
      Exception exception, int expectedStatus, String expectedType, String expectedMessage)
      throws Exception {
    NamespacesApiHandler handler = mock(NamespacesApiHandler.class);
    if (expectedStatus == 409) {
      when(handler.createNamespace(any())).thenThrow(exception);
    } else {
      when(handler.getNamespace("foo")).thenThrow(exception);
    }
    MockMvcBuilders.standaloneSetup(new NamespacesController(handler))
        .setMessageConverters(new MappingJackson2HttpMessageConverter())
        .build()
        .perform(
            expectedStatus == 409
                ? post("/hts/namespaces")
                    .contentType("application/json")
                    .content("{\"namespaceName\":\"foo\"}")
                : get("/hts/namespaces/foo"))
        .andExpect(status().is(expectedStatus))
        .andExpect(jsonPath("$.message").value(expectedMessage))
        .andExpect(jsonPath("$.type").value(expectedType))
        .andExpect(jsonPath("$.stacktrace").doesNotExist())
        .andExpect(jsonPath("$.cause").doesNotExist());
  }

  static Stream<Arguments> failures() {
    Throwable cause = new IllegalStateException("internal storage details");
    return Stream.of(
        Arguments.of(
            new NotFoundException("message", cause),
            404,
            "NotFoundException",
            "Namespace metadata does not exist."),
        Arguments.of(
            new AlreadyExistsException("Namespace", "foo", cause),
            409,
            "AlreadyExistsException",
            "Namespace name already exists."),
        Arguments.of(
            new DataAccessResourceFailureException("message", cause),
            500,
            "NamespaceException",
            "Namespace metadata operation failed."),
        Arguments.of(
            new IllegalStateException("message", cause),
            500,
            "NamespaceException",
            "Namespace metadata operation failed."),
        Arguments.of(
            new BadCredentialsException("message", cause),
            401,
            "AuthenticationRequiredException",
            "Authentication required."),
        Arguments.of(
            new AccessDeniedException("message", cause),
            403,
            "PermissionDeniedException",
            "Access denied."));
  }

  @Test
  void unexpectedMutationFailureUsesSafeGenericResponse() throws Exception {
    NamespacesApiHandler handler = mock(NamespacesApiHandler.class);
    when(handler.createNamespace(any()))
        .thenThrow(new IllegalStateException("secret property value"));
    MockMvcBuilders.standaloneSetup(new NamespacesController(handler))
        .setMessageConverters(new MappingJackson2HttpMessageConverter())
        .build()
        .perform(
            post("/hts/namespaces")
                .contentType("application/json")
                .content("{\"namespaceName\":\"foo\"}"))
        .andExpect(status().isInternalServerError())
        .andExpect(jsonPath("$.type").value("NamespaceException"))
        .andExpect(jsonPath("$.message").value("Namespace metadata operation failed."))
        .andExpect(jsonPath("$.cause").doesNotExist());
  }

  @Test
  void invalidNamespaceDocumentReturnsBadRequest() throws Exception {
    NamespacesApiHandler handler = mock(NamespacesApiHandler.class);
    when(handler.updateNamespace(eq("foo"), any()))
        .thenThrow(new InvalidNamespaceDocumentException());
    MockMvcBuilders.standaloneSetup(new NamespacesController(handler))
        .setMessageConverters(new MappingJackson2HttpMessageConverter())
        .build()
        .perform(
            put("/hts/namespaces/foo")
                .contentType("application/json")
                .content(
                    "{\"namespaceUuid\":\"identifier\",\"namespaceName\":\"wrong\",\"properties\":{},\"revision\":\"1\"}"))
        .andExpect(status().isBadRequest())
        .andExpect(jsonPath("$.type").value("InvalidRequestException"))
        .andExpect(jsonPath("$.message").value("Invalid namespace document."))
        .andExpect(jsonPath("$.stacktrace").doesNotExist())
        .andExpect(jsonPath("$.cause").doesNotExist());
  }

  @Test
  void testHandlerResponseBodyHeadersAndStatusReachEveryEndpoint() throws Exception {
    NamespacesApiHandler handler = mock(NamespacesApiHandler.class);
    HttpHeaders headers = new HttpHeaders();
    headers.add("X-Namespace", "foo");
    NamespaceMetadataResponse metadata =
        NamespaceMetadataResponse.builder()
            .namespaceUuid("identifier")
            .namespaceName("foo")
            .properties(Collections.singletonMap("bar", "one"))
            .revision("1")
            .build();
    when(handler.createNamespace(any()))
        .thenReturn(
            ApiResponse.<NamespaceMetadataResponse>builder()
                .responseBody(metadata)
                .httpHeaders(headers)
                .httpStatus(HttpStatus.CREATED)
                .build());
    when(handler.getNamespace("foo"))
        .thenReturn(
            ApiResponse.<NamespaceMetadataResponse>builder()
                .responseBody(metadata)
                .httpHeaders(headers)
                .httpStatus(HttpStatus.ACCEPTED)
                .build());
    when(handler.updateNamespace(eq("foo"), any()))
        .thenReturn(
            ApiResponse.<NamespaceMetadataResponse>builder()
                .responseBody(metadata)
                .httpHeaders(headers)
                .httpStatus(HttpStatus.OK)
                .build());
    when(handler.deleteNamespace("foo"))
        .thenReturn(
            ApiResponse.<Void>builder()
                .httpHeaders(headers)
                .httpStatus(HttpStatus.NO_CONTENT)
                .build());
    MockMvc mockMvc =
        MockMvcBuilders.standaloneSetup(new NamespacesController(handler))
            .setMessageConverters(new MappingJackson2HttpMessageConverter())
            .build();
    mockMvc
        .perform(
            post("/hts/namespaces")
                .contentType("application/json")
                .content("{\"namespaceName\":\"foo\",\"properties\":{\"bar\":\"one\"}}"))
        .andExpect(status().isCreated())
        .andExpect(header().string("X-Namespace", "foo"))
        .andExpect(jsonPath("$.namespaceUuid").value("identifier"))
        .andExpect(jsonPath("$.properties.bar").value("one"));
    mockMvc
        .perform(get("/hts/namespaces/foo"))
        .andExpect(status().isAccepted())
        .andExpect(header().string("X-Namespace", "foo"))
        .andExpect(jsonPath("$.namespaceName").value("foo"))
        .andExpect(jsonPath("$.properties.bar").value("one"));
    mockMvc
        .perform(
            put("/hts/namespaces/foo")
                .contentType("application/json")
                .content(
                    "{\"namespaceUuid\":\"identifier\",\"namespaceName\":\"foo\",\"properties\":{\"bar\":\"two\"},\"revision\":\"1\"}"))
        .andExpect(status().isOk())
        .andExpect(header().string("X-Namespace", "foo"))
        .andExpect(jsonPath("$.properties.bar").value("one"));
    mockMvc
        .perform(delete("/hts/namespaces/foo"))
        .andExpect(status().isNoContent())
        .andExpect(header().string("X-Namespace", "foo"))
        .andExpect(content().string(""));
  }
}
