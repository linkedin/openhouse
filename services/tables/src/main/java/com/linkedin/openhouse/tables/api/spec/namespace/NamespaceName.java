package com.linkedin.openhouse.tables.api.spec.namespace;

import static com.linkedin.openhouse.common.api.validator.ValidatorConstants.ALPHA_NUM_UNDERSCORE_REGEX;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import javax.validation.Constraint;
import javax.validation.Payload;
import javax.validation.ReportAsSingleViolation;
import javax.validation.constraints.NotNull;
import javax.validation.constraints.Pattern;
import javax.validation.constraints.Size;

@Target({ElementType.TYPE_USE, ElementType.PARAMETER})
@Retention(RetentionPolicy.RUNTIME)
@Constraint(validatedBy = {})
@ReportAsSingleViolation
@NotNull
@Size(min = 1, max = 128)
@Pattern(regexp = ALPHA_NUM_UNDERSCORE_REGEX)
public @interface NamespaceName {
  String message() default "Namespace must contain 1 to 128 letters, digits, or underscores";

  Class<?>[] groups() default {};

  Class<? extends Payload>[] payload() default {};
}
