package com.linkedin.openhouse.jobs.config;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.ToString;

@Getter
@Setter
@AllArgsConstructor
@NoArgsConstructor
@ToString
@Builder(toBuilder = true)
@EqualsAndHashCode
public class JobLaunchConf implements Serializable {
  private String type;
  private String className;
  private String proxyUser;
  @Builder.Default private Map<String, String> executionTags = new HashMap<>();
  @Builder.Default private List<String> args = new ArrayList<>();
  private String jarPath;
  @Builder.Default private List<String> jars = new ArrayList<>();
  @Builder.Default private List<String> dependencies = new ArrayList<>();
  @Builder.Default private Map<String, String> sparkProperties = new HashMap<>();
  private String engineType;
  private String sparkVersion;

  public JobLaunchConf(
      String type,
      String className,
      String proxyUser,
      Map<String, String> executionTags,
      List<String> args,
      String jarPath,
      List<String> dependencies,
      Map<String, String> sparkProperties,
      String engineType,
      String sparkVersion) {
    this(
        type,
        className,
        proxyUser,
        executionTags,
        args,
        jarPath,
        new ArrayList<>(),
        dependencies,
        sparkProperties,
        engineType,
        sparkVersion);
  }
}
