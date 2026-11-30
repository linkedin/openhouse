package com.linkedin.openhouse.tables.readbridge;

import com.linkedin.openhouse.common.exception.CommitRejectedException;
import com.linkedin.openhouse.common.exception.TableConfigUnavailableException;
import com.linkedin.openhouse.internal.catalog.PendingCommit;
import com.linkedin.openhouse.internal.catalog.PreCommitCheck;
import com.linkedin.openhouse.tables.config.CatalogRequestContext;
import com.linkedin.openhouse.tables.config.TablesMvcConstants;

/**
 * The column-default rules every table commit must pass, as a {@link PreCommitCheck}: the catalog
 * runs it after its stale-base check and before anything is written. The rules judge the commit's
 * schema and snapshots against the table's current version.
 *
 * <ol>
 *   <li>A committed {@code required-capability.column-defaults=true} cannot be changed or removed.
 *   <li>Every commit, renames included, must pass {@link ReadBridgeStripProtection#enforce}. Type 2
 *       counts the commit's client as default-aware when it declares the {@code column-defaults}
 *       capability, so a snapshot commit outside a request cannot touch a table with column
 *       defaults.
 * </ol>
 *
 * <p>A request with the column-default policy bypass ({@link
 * TablesMvcConstants#HTTP_HEADER_COLUMN_DEFAULT_POLICY_BYPASS}), read from its {@link
 * CatalogRequestContext}, skips both, so an operator can repair a table whose stored default cannot
 * be applied. It still cannot declare such a default, or one that does not fit every schema version
 * ({@link ReadBridgeStripProtection#rejectUnusableDefaults}): every load of the table would fail.
 */
public class ColumnDefaultCommitPolicy implements PreCommitCheck {

  private static final String PROPERTY = ReadBridgeConfigResolver.COLUMN_DEFAULTS_CAPABILITY_PROP;

  private final CatalogRequestContext requestContext;

  private final ClientCapabilityGate clientGate;

  private final ReadBridgeStripProtection columnDefaultRules;

  public ColumnDefaultCommitPolicy(
      CatalogRequestContext requestContext,
      ClientCapabilityGate clientGate,
      ReadBridgeStripProtection columnDefaultRules) {
    this.requestContext = requestContext;
    this.clientGate = clientGate;
    this.columnDefaultRules = columnDefaultRules;
  }

  @Override
  public String getName() {
    return "column-default";
  }

  /**
   * @throws CommitRejectedException if the commit changes or removes a committed opt-in, breaks
   *     Type 1 or Type 2, or declares a column default that cannot be applied or does not fit a
   *     schema version
   * @throws TableConfigUnavailableException if a default the table declares cannot be applied
   */
  @Override
  public void check(PendingCommit commit) {
    if (requestContext.columnDefaultPolicyBypass()) {
      columnDefaultRules.rejectUnusableDefaults(commit);
      return;
    }
    keepOptIn(commit);
    columnDefaultRules.enforce(commit, clientGate);
  }

  /**
   * Keeps {@link ReadBridgeConfigResolver#COLUMN_DEFAULTS_CAPABILITY_PROP} once committed as {@code
   * true}: it cannot be changed or removed. {@code false}, an invalid value and an absent property
   * remain mutable so a table can still opt in later. Comparing with the commit's base keeps
   * transaction retries from overwriting a value committed concurrently.
   */
  private static void keepOptIn(PendingCommit commit) {
    String committed = commit.getBase().map(base -> base.properties().get(PROPERTY)).orElse(null);
    if (committed != null
        && "true".equalsIgnoreCase(committed.trim())
        && !committed.equals(commit.getProperties().get(PROPERTY))) {
      throw new CommitRejectedException(
          String.format(
              "Table property %s is immutable once set to true on table %s; cannot change or"
                  + " remove it without the column-default policy override.",
              PROPERTY, commit.getTableIdentifier()));
    }
  }
}
