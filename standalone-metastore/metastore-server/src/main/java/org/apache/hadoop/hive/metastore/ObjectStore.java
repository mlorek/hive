/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hadoop.hive.metastore;

import static org.apache.hadoop.hive.metastore.Batchable.NO_BATCHING;
import static org.apache.hadoop.hive.metastore.conf.MetastoreConf.ConfVars.COMPACTOR_USE_CUSTOM_POOL;
import static org.apache.hadoop.hive.metastore.utils.MetaStoreUtils.*;
import static org.apache.hadoop.hive.metastore.metastore.impl.TableStoreImpl.convertToFieldSchemas;
import static org.apache.hadoop.hive.metastore.metastore.impl.TableStoreImpl.convertToMStorageDescriptor;
import static org.apache.hadoop.hive.metastore.metastore.impl.TableStoreImpl.convertToStorageDescriptor;
import static org.apache.hadoop.hive.metastore.utils.MetaStoreUtils.getDefaultCatalog;
import static org.apache.hadoop.hive.metastore.utils.StringUtils.normalizeIdentifier;

import java.io.IOException;
import java.net.InetAddress;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Set;
import java.util.LinkedHashSet;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import javax.jdo.JDODataStoreException;
import javax.jdo.JDOException;
import javax.jdo.JDOObjectNotFoundException;
import javax.jdo.PersistenceManager;
import javax.jdo.Query;
import javax.jdo.Transaction;
import javax.jdo.datastore.JDOConnection;
import javax.jdo.identity.IntIdentity;

import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.classification.InterfaceStability;
import org.apache.hadoop.conf.Configurable;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.common.DatabaseName;
import org.apache.hadoop.hive.common.StatsSetupConst;
import org.apache.hadoop.hive.common.TableName;
import org.apache.hadoop.hive.common.ValidReaderWriteIdList;
import org.apache.hadoop.hive.common.ValidWriteIdList;
import org.apache.hadoop.hive.metastore.directsql.MetaStoreDirectSql;
import org.apache.hadoop.hive.metastore.api.AlreadyExistsException;
import org.apache.hadoop.hive.metastore.api.Catalog;
import org.apache.hadoop.hive.metastore.api.CheckConstraintsRequest;
import org.apache.hadoop.hive.metastore.api.ColumnInternalFormat;
import org.apache.hadoop.hive.metastore.api.ColumnStatistics;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsDesc;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsObj;
import org.apache.hadoop.hive.metastore.api.CreationMetadata;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.AddPackageRequest;
import org.apache.hadoop.hive.metastore.api.DropPackageRequest;
import org.apache.hadoop.hive.metastore.api.DatabaseType;
import org.apache.hadoop.hive.metastore.api.DataConnector;
import org.apache.hadoop.hive.metastore.api.ErasurePolicy;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.Function;
import org.apache.hadoop.hive.metastore.api.FunctionType;
import org.apache.hadoop.hive.metastore.api.GetPackageRequest;
import org.apache.hadoop.hive.metastore.api.GetPartitionsFilterSpec;
import org.apache.hadoop.hive.metastore.api.GetProjectionsSpec;
import org.apache.hadoop.hive.metastore.api.HiveObjectPrivilege;
import org.apache.hadoop.hive.metastore.api.HiveObjectRef;
import org.apache.hadoop.hive.metastore.api.HiveObjectType;
import org.apache.hadoop.hive.metastore.api.Index;
import org.apache.hadoop.hive.metastore.api.IndexType;
import org.apache.hadoop.hive.metastore.api.ISchema;
import org.apache.hadoop.hive.metastore.api.ISchemaName;
import org.apache.hadoop.hive.metastore.api.InvalidInputException;
import org.apache.hadoop.hive.metastore.api.InvalidObjectException;
import org.apache.hadoop.hive.metastore.api.InvalidOperationException;
import org.apache.hadoop.hive.metastore.api.ListPackageRequest;
import org.apache.hadoop.hive.metastore.api.ListStoredProcedureRequest;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.hadoop.hive.metastore.api.Package;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.PartitionFilterMode;
import org.apache.hadoop.hive.metastore.api.PartitionValuesResponse;
import org.apache.hadoop.hive.metastore.api.PartitionValuesRow;
import org.apache.hadoop.hive.metastore.api.PolicyInfo;
import org.apache.hadoop.hive.metastore.api.PrimaryKeysRequest;
import org.apache.hadoop.hive.metastore.api.PrincipalType;
import org.apache.hadoop.hive.metastore.api.QueryState;
import org.apache.hadoop.hive.metastore.api.ResourceType;
import org.apache.hadoop.hive.metastore.api.ResourceUri;
import org.apache.hadoop.hive.metastore.api.ReplicationMetricList;
import org.apache.hadoop.hive.metastore.api.GetReplicationMetricsRequest;
import org.apache.hadoop.hive.metastore.api.ReplicationMetrics;
import org.apache.hadoop.hive.metastore.api.ScheduledQuery;
import org.apache.hadoop.hive.metastore.api.ScheduledQueryKey;
import org.apache.hadoop.hive.metastore.api.ScheduledQueryMaintenanceRequest;
import org.apache.hadoop.hive.metastore.api.ScheduledQueryPollRequest;
import org.apache.hadoop.hive.metastore.api.ScheduledQueryPollResponse;
import org.apache.hadoop.hive.metastore.api.ScheduledQueryProgressInfo;
import org.apache.hadoop.hive.metastore.api.SchemaCompatibility;
import org.apache.hadoop.hive.metastore.api.SchemaType;
import org.apache.hadoop.hive.metastore.api.SchemaValidation;
import org.apache.hadoop.hive.metastore.api.SchemaVersion;
import org.apache.hadoop.hive.metastore.api.SchemaVersionDescriptor;
import org.apache.hadoop.hive.metastore.api.SchemaVersionState;
import org.apache.hadoop.hive.metastore.api.SerDeInfo;
import org.apache.hadoop.hive.metastore.api.SerdeType;
import org.apache.hadoop.hive.metastore.api.StoredProcedure;
import org.apache.hadoop.hive.metastore.api.TableParamsUpdate;
import org.apache.hadoop.hive.metastore.api.Type;
import org.apache.hadoop.hive.metastore.client.builder.GetPartitionsArgs;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf.ConfVars;
import org.apache.hadoop.hive.metastore.metastore.GetHelper;
import org.apache.hadoop.hive.metastore.metastore.GetListHelper;
import org.apache.hadoop.hive.metastore.metastore.PersistenceManagerProxy;
import org.apache.hadoop.hive.metastore.metastore.iface.PrivilegeStore;
import org.apache.hadoop.hive.metastore.metrics.Metrics;
import org.apache.hadoop.hive.metastore.metrics.MetricsConstants;
import org.apache.hadoop.hive.metastore.model.FetchGroups;
import org.apache.hadoop.hive.metastore.model.MErasureIndex;
import org.apache.hadoop.hive.metastore.model.MErasurePolicy;
import org.apache.hadoop.hive.metastore.model.MCatalog;
import org.apache.hadoop.hive.metastore.model.MColumnDescriptor;
import org.apache.hadoop.hive.metastore.model.MErasurePolicyBinding;
import org.apache.hadoop.hive.metastore.model.MErasurePolicyBindingMember;
import org.apache.hadoop.hive.metastore.model.MErasurePolicyBindingResolved;
import org.apache.hadoop.hive.metastore.model.MErasurePolicyLifecycleEvent;
import org.apache.hadoop.hive.metastore.model.MErasurePolicyVersion;
import org.apache.hadoop.hive.metastore.model.MErasureRunAudit;
import org.apache.hadoop.hive.metastore.model.MErasureRunAuditIdentity;
import org.apache.hadoop.hive.metastore.model.MErasureRunLock;
import org.apache.hadoop.hive.metastore.directsql.MetastoreDirectSqlUtils;
import org.apache.hadoop.hive.metastore.model.MPolicyPriv;
import org.apache.hadoop.hive.metastore.model.MTable;
import org.apache.hadoop.hive.metastore.model.MStorageDescriptor;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.model.MConstraint;
import org.apache.hadoop.hive.metastore.model.MCreationMetadata;
import org.apache.hadoop.hive.metastore.model.MDBPrivilege;
import org.apache.hadoop.hive.metastore.model.MDataConnector;
import org.apache.hadoop.hive.metastore.model.MDCPrivilege;
import org.apache.hadoop.hive.metastore.model.MDatabase;
import org.apache.hadoop.hive.metastore.model.MFieldSchema;
import org.apache.hadoop.hive.metastore.model.MFunction;
import org.apache.hadoop.hive.metastore.model.MGlobalPrivilege;
import org.apache.hadoop.hive.metastore.model.MIndex;
import org.apache.hadoop.hive.metastore.model.MISchema;
import org.apache.hadoop.hive.metastore.model.MMetastoreDBProperties;
import org.apache.hadoop.hive.metastore.model.MPackage;
import org.apache.hadoop.hive.metastore.model.MPartitionEvent;
import org.apache.hadoop.hive.metastore.model.MResourceUri;
import org.apache.hadoop.hive.metastore.model.MScheduledExecution;
import org.apache.hadoop.hive.metastore.model.MScheduledQuery;
import org.apache.hadoop.hive.metastore.model.MSchemaVersion;
import org.apache.hadoop.hive.metastore.model.MSerDeInfo;
import org.apache.hadoop.hive.metastore.model.MStoredProc;
import org.apache.hadoop.hive.metastore.model.MType;
import org.apache.hadoop.hive.metastore.model.MVersionTable;
import org.apache.hadoop.hive.metastore.model.MReplicationMetrics;
import org.apache.hadoop.hive.metastore.properties.CachingPropertyStore;
import org.apache.hadoop.hive.metastore.properties.PropertyStore;
import org.apache.hadoop.hive.metastore.metastore.RawStoreBundle;
import org.apache.hadoop.hive.metastore.metastore.MetaDescriptor;
import org.apache.hadoop.hive.metastore.metastore.TransactionHandler;
import org.apache.hadoop.hive.metastore.tools.SQLGenerator;
import org.apache.hadoop.hive.metastore.utils.JavaUtils;
import org.apache.hadoop.hive.metastore.utils.MetaStoreServerUtils;
import org.datanucleus.store.rdbms.exceptions.MissingTableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.cronutils.model.CronType;
import com.cronutils.model.definition.CronDefinition;
import com.cronutils.model.definition.CronDefinitionBuilder;
import com.cronutils.model.time.ExecutionTime;
import com.cronutils.parser.CronParser;
import com.google.common.annotations.VisibleForTesting;

/**
 * This class is the interface between the application logic and the database
 * store that contains the objects. Refrain putting any logic in mode.M* objects
 * or in this file as former could be auto generated and this class would need
 * to be made into a interface that can read both from a database and a
 * filestore.
 */
public class ObjectStore implements RawStore, Configurable {
  protected int batchSize = NO_BATCHING;

  /**
  * Verify the schema only once per JVM since the db connection info is static
  */
  private static final AtomicBoolean isSchemaVerified = new AtomicBoolean(false);
  private static final Logger LOG = LoggerFactory.getLogger(ObjectStore.class);
  private int RM_PROGRESS_COL_WIDTH = 10000;
  private int RM_METADATA_COL_WIDTH = 4000;
  private int ORACLE_DB_MAX_COL_WIDTH = 4000;

  private enum TXN_STATUS {
    NO_STATE, OPEN, COMMITED, ROLLBACK
  }

  /**
   * Java system properties for configuring SSL to the database store
   */
  public static final String TRUSTSTORE_PATH_KEY = "javax.net.ssl.trustStore";
  public static final String TRUSTSTORE_PASSWORD_KEY = "javax.net.ssl.trustStorePassword";
  public static final String TRUSTSTORE_TYPE_KEY = "javax.net.ssl.trustStoreType";

  private static final String JDO_PARAM = ":param";

  /** Constant declaring a query parameter of type string and name key. */
  private static final String PTYPARAM_STR_KEY = "java.lang.String key";
  /** Constant declaring a property query predicate using equality. */
  private static final String PTYARG_EQ_KEY = "this.propertyKey == key";

  private boolean isInitialized = false;
  protected PersistenceManager pm = null;
  protected SQLGenerator sqlGenerator = null;
  private MetaStoreDirectSql directSql = null;
  protected DatabaseProduct dbType = null;
  protected Configuration conf;
  private volatile int openTrasactionCalls = 0;
  private Transaction currentTransaction = null;
  private TXN_STATUS transactionStatus = TXN_STATUS.NO_STATE;
  private PropertyStore propertyStore;

  public ObjectStore() {
  }

  @Override
  public Configuration getConf() {
    return conf;
  }

  /**
   * Called whenever this object is instantiated using ReflectionUtils, and also
   * on connection retries. In cases of connection retries, conf will usually
   * contain modified values.
   */
  @Override
  @SuppressWarnings("nls")
  public void setConf(Configuration conf) {
    isInitialized = false;
    this.conf = conf;
    configureSSL(conf);
    PersistenceManagerProvider.updatePmfProperties(conf);

    assert (!isActiveTransaction());
    shutdown();
    // Always want to re-create pm as we don't know if it were created by the
    // most recent instance of the pmf
    pm = null;
    directSql = null;
    openTrasactionCalls = 0;
    currentTransaction = null;
    transactionStatus = TXN_STATUS.NO_STATE;

    initialize();
    
    this.batchSize = MetastoreConf.getIntVar(conf, ConfVars.RAWSTORE_PARTITION_BATCH_SIZE);

    if (!isInitialized) {
      throw new RuntimeException("Unable to create persistence manager. Check log for details");
    } else {
      LOG.debug("Initialized ObjectStore");
    }
  }

  @SuppressWarnings("nls")
  private void initialize() {
    LOG.debug("ObjectStore, initialize called");
    // if this method fails, PersistenceManagerProvider will retry for the configured number of times
    // before giving up
    boolean isForCompactor = MetastoreConf.getBoolVar(conf, COMPACTOR_USE_CUSTOM_POOL);
    pm = PersistenceManagerProvider.getPersistenceManager(isForCompactor);
    LOG.info("RawStore: {}, with PersistenceManager: {}" +
        " created in the thread with id: {}", this, pm, Thread.currentThread().getId());

    isInitialized = pm != null;
    if (isInitialized) {
      dbType = PersistenceManagerProvider.getDatabaseProduct();
      sqlGenerator = new SQLGenerator(dbType, conf);
      if (MetastoreConf.getBoolVar(getConf(), ConfVars.TRY_DIRECT_SQL)) {
        String schema = PersistenceManagerProvider.getProperty("javax.jdo.mapping.Schema");
        schema = org.apache.commons.lang3.StringUtils.defaultIfBlank(schema, null);
        directSql = new MetaStoreDirectSql(pm, conf, schema);
      }
    }
    if (propertyStore == null) {
      propertyStore = new CachingPropertyStore(new JdoPropertyStore(this), conf);
    }
  }

  /**
   * @return the property store instance
   */
  @Override
  public PropertyStore getPropertyStore() {
    return propertyStore;
  }

  /**
   * Configure SSL encryption to the database store.
   *
   * The following properties must be set correctly to enable encryption:
   *
   * 1. {@link MetastoreConf.ConfVars#DBACCESS_USE_SSL}
   * 2. {@link MetastoreConf.ConfVars#CONNECT_URL_KEY}
   * 3. {@link MetastoreConf.ConfVars#DBACCESS_SSL_TRUSTSTORE_PATH}
   * 4. {@link MetastoreConf.ConfVars#DBACCESS_SSL_TRUSTSTORE_PASSWORD}
   * 5. {@link MetastoreConf.ConfVars#DBACCESS_SSL_TRUSTSTORE_TYPE}
   *
   * The last three properties directly map to JSSE (Java) system properties. The Java layer will handle enabling
   * encryption once these properties are set.
   *
   * Additionally, {@link MetastoreConf.ConfVars#CONNECT_URL_KEY} must have the database-specific SSL flag in the connection URL.
   *
   * @param conf configuration values
   */
  private static void configureSSL(Configuration conf) {
    configureSSLDeprecated(conf); // TODO: Deprecate this method

    boolean useSSL = MetastoreConf.getBoolVar(conf, ConfVars.DBACCESS_USE_SSL);

    if (useSSL) {
      try {
        LOG.info("Setting SSL properties to connect to the database store");
        String trustStorePath = MetastoreConf.getVar(conf, ConfVars.DBACCESS_SSL_TRUSTSTORE_PATH).trim();
        // Specifying a truststore path is not necessary. If one is not provided, then the default Java truststore path will be used instead.
        if (!trustStorePath.isEmpty()) {
          System.setProperty(TRUSTSTORE_PATH_KEY, trustStorePath);
        } else {
          LOG.info(ConfVars.DBACCESS_SSL_TRUSTSTORE_PATH.toString() + " has not been set. Defaulting to jssecacerts, if it exists. Otherwise, cacerts.");
        }
        // If the truststore password has been configured and redacted properly using the Hadoop CredentialProvider API, then
        // MetastoreConf.getPassword() will securely decrypt it. Otherwise, it will default to being read in from the
        // configuration file in plain text.
        String trustStorePassword = MetastoreConf.getPassword(conf, ConfVars.DBACCESS_SSL_TRUSTSTORE_PASSWORD);
        if (!trustStorePassword.isEmpty()) {
          System.setProperty(TRUSTSTORE_PASSWORD_KEY, trustStorePassword);
        } else {
          LOG.info(ConfVars.DBACCESS_SSL_TRUSTSTORE_PASSWORD.toString() + " has not been set. Using default Java truststore password.");
        }
        // Already validated in MetaStoreConf
        String trustStoreType = MetastoreConf.getVar(conf, ConfVars.DBACCESS_SSL_TRUSTSTORE_TYPE);
        System.setProperty(TRUSTSTORE_TYPE_KEY, trustStoreType);
      } catch (IOException e) {
        throw new RuntimeException("Failed to set the SSL properties to connect to the database store.", e);
      }
    }
  }

  /**
   * Configure the SSL properties of the connection from provided config
   *
   * This method was kept for backwards compatibility purposes.
   *
   * The property {@link MetastoreConf.ConfVars#DBACCESS_SSL_PROPS} was deprecated in HIVE-20992 in favor of more
   * transparent and user-friendly properties.
   *
   * Please use the MetastoreConf.ConfVars#DBACCESS_SSL_* instead. Setting those properties will overwrite the values
   * of the deprecated property.
   *
   * The process of completely removing this property and its functionality is being tracked in HIVE-21024.
   *
   * @param conf configuration values
   */
  @Deprecated
  private static void configureSSLDeprecated(Configuration conf) {
    // SSL support
    String sslPropString = MetastoreConf.getVar(conf, ConfVars.DBACCESS_SSL_PROPS);
    if (org.apache.commons.lang3.StringUtils.isNotEmpty(sslPropString)) {
      LOG.warn("Configuring SSL using a deprecated key " + ConfVars.DBACCESS_SSL_PROPS.toString() +
              ". This may be removed in the future. See HIVE-20992 for more details.");
      LOG.info("Metastore setting SSL properties of the connection to backend DB");
      for (String sslProp : sslPropString.split(",")) {
        String[] pair = sslProp.trim().split("=");
        if (pair.length == 2) {
          System.setProperty(pair[0].trim(), pair[1].trim());
        } else {
          LOG.warn("Invalid metastore property value for {}", ConfVars.DBACCESS_SSL_PROPS);
        }
      }
    }
  }

  @InterfaceAudience.LimitedPrivate({"HCATALOG"})
  @InterfaceStability.Evolving
  public PersistenceManager getPersistenceManager() {
    return PersistenceManagerProvider.getPersistenceManager();
  }

  @Override
  public void shutdown() {
    LOG.info("RawStore: {}, with PersistenceManager: {} will be shutdown", this, pm);
    if (pm != null) {
      pm.close();
      pm = null;
    }
  }

  /**
   * Opens a new one or the one already created. Every call of this function must
   * have corresponding commit or rollback function call.
   *
   * @return an active transaction
   */
  @Override
  public boolean openTransaction() {
    openTrasactionCalls++;
    if (openTrasactionCalls == 1) {
      currentTransaction = pm.currentTransaction();
      currentTransaction.begin();
      transactionStatus = TXN_STATUS.OPEN;
    } else {
      // openTransactionCalls > 1 means this is an interior transaction
      // We should already have a transaction created that is active.
      if ((currentTransaction == null) || (!currentTransaction.isActive())){
        throw new RuntimeException("openTransaction called in an interior"
            + " transaction scope, but currentTransaction is not active.");
      }
    }

    boolean result = currentTransaction.isActive();
    debugLog("Open transaction: count = " + openTrasactionCalls + ", isActive = " + result);
    return result;
  }

  @SuppressWarnings("unchecked, rawtypes")
  @Override
  public <T> T unwrap(Class<T> iface) {
    if (pm == null) {
      throw new IllegalStateException("ObjectStore hasn't been initialized yet");
    }
    MetaDescriptor descriptor = iface.getAnnotation(MetaDescriptor.class);
    if (descriptor == null) {
      throw new IllegalArgumentException("Unable to unwrap the store as " + iface);
    }
    String ifaceKey = "metastore." + descriptor.alias() + ".store.impl";
    String implClassName = conf.getTrimmed(ifaceKey);
    Class<?> ifaceImpl = StringUtils.isNotEmpty(implClassName)
        ? conf.getClass(ifaceKey, descriptor.defaultImpl())
        : descriptor.defaultImpl();
    T simpl = (T) JavaUtils.newInstance(ifaceImpl);
    List<Query> openQueries = new LinkedList<>();
    if (simpl instanceof RawStoreBundle rsb) {
      rsb.setBaseStore(this);
      rsb.setPersistentManager(PersistenceManagerProxy.getProxy(pm, openQueries));
    }
    return TransactionHandler.getProxy(iface, new TransactionHandler<>(this, simpl, openQueries));
  }

  @VisibleForTesting
  public RawStoreBundle createRawStoreBundle() {
    final ObjectStore objectStore = this;
    return new RawStoreBundle() {
      @Override
      public RawStore getBaseStore() {
        return objectStore;
      }

      @Override
      public PersistenceManager getPersistentManager() {
        return objectStore.pm;
      }
    };
  }

  /**
   * if this is the commit of the first open call then an actual commit is
   * called.
   *
   * @return Always returns true
   */
  @Override
  @SuppressWarnings("nls")
  public boolean commitTransaction() {
    if (TXN_STATUS.ROLLBACK == transactionStatus) {
      debugLog("Commit transaction: rollback");
      return false;
    }
    if (openTrasactionCalls <= 0) {
      RuntimeException e = new RuntimeException("commitTransaction was called but openTransactionCalls = "
          + openTrasactionCalls + ". This probably indicates that there are unbalanced " +
          "calls to openTransaction/commitTransaction");
      LOG.error("Unbalanced calls to open/commit Transaction", e);
      throw e;
    }
    if (!currentTransaction.isActive()) {
      RuntimeException e = new RuntimeException("commitTransaction was called but openTransactionCalls = "
          + openTrasactionCalls + ". This probably indicates that there are unbalanced " +
          "calls to openTransaction/commitTransaction");
      LOG.error("Unbalanced calls to open/commit Transaction", e);
      throw e;
    }
    openTrasactionCalls--;
    debugLog("Commit transaction: count = " + openTrasactionCalls + ", isactive "+ currentTransaction.isActive());

    if ((openTrasactionCalls == 0) && currentTransaction.isActive()) {
      transactionStatus = TXN_STATUS.COMMITED;
      currentTransaction.commit();
    }
    return true;
  }

  /**
   * @return true if there is an active transaction. If the current transaction
   *         is either committed or rolled back it returns false
   */
  @Override
  public boolean isActiveTransaction() {
    if (currentTransaction == null) {
      return false;
    }
    return currentTransaction.isActive();
  }

  /**
   * Rolls back the current transaction if it is active
   */
  @Override
  public void rollbackTransaction() {
    debugLog("Rollback transaction, isActive: " + isActiveTransaction());
    try {
      if (isActiveTransaction() && transactionStatus != TXN_STATUS.ROLLBACK) {
        currentTransaction.rollback();
      }
    } finally {
      openTrasactionCalls = 0;
      transactionStatus = TXN_STATUS.ROLLBACK;
      // remove all detached objects from the cache, since the transaction is
      // being rolled back they are no longer relevant, and this prevents them
      // from reattaching in future transactions
      pm.evictAll();
    }
  }

  @Override
  public void createCatalog(Catalog cat) throws MetaException {
    LOG.debug("Creating catalog {}", cat);
    boolean committed = false;
    MCatalog mCat = catToMCat(cat);
    try {
      openTransaction();
      pm.makePersistent(mCat);
      committed = commitTransaction();
    } finally {
      rollbackAndCleanup(committed, null);
    }
  }

  @Override
  public void alterCatalog(String catName, Catalog cat)
      throws MetaException, InvalidOperationException {
    if (!cat.getName().equals(catName)) {
      throw new InvalidOperationException("You cannot change a catalog's name");
    }
    boolean committed = false;
    try {
      MCatalog mCat = getMCatalog(catName);
      if (org.apache.commons.lang3.StringUtils.isNotBlank(cat.getLocationUri())) {
        mCat.setLocationUri(cat.getLocationUri());
      }
      if (org.apache.commons.lang3.StringUtils.isNotBlank(cat.getDescription())) {
        mCat.setDescription(cat.getDescription());
      }
      mCat.setParameters(cat.getParameters());
      openTransaction();
      pm.makePersistent(mCat);
      committed = commitTransaction();
    } finally {
      rollbackAndCleanup(committed, null);
    }
  }

  @Override
  public Catalog getCatalog(String catalogName) throws NoSuchObjectException, MetaException {
    LOG.debug("Fetching catalog {}", catalogName);
    MCatalog mCat = getMCatalog(catalogName);
    if (mCat == null) {
      throw new NoSuchObjectException("No catalog " + catalogName);
    }
    return mCatToCat(mCat);
  }

  @Override
  public List<String> getCatalogs() {
    LOG.debug("Fetching all catalog names");
    boolean commited = false;
    List<String> catalogs = null;

    String queryStr = "select name from org.apache.hadoop.hive.metastore.model.MCatalog";
    Query query = null;

    openTransaction();
    try {
      query = pm.newQuery(queryStr);
      query.setResult("name");
      catalogs = new ArrayList<>((Collection<String>) query.execute());
      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, query);
    }
    Collections.sort(catalogs);
    return catalogs;
  }

  @Override
  public void dropCatalog(String catalogName) throws NoSuchObjectException, MetaException {
    LOG.debug("Dropping catalog {}", catalogName);
    boolean committed = false;
    try {
      openTransaction();
      MCatalog mCat = getMCatalog(catalogName);
      pm.retrieve(mCat);
      if (mCat == null) {
        throw new NoSuchObjectException("No catalog " + catalogName);
      }
      pm.deletePersistent(mCat);
      committed = commitTransaction();
    } finally {
      rollbackAndCleanup(committed, null);
    }
  }

  private MCatalog getMCatalog(String catalogName) {
    boolean committed = false;
    Query query = null;
    try {
      openTransaction();
      catalogName = normalizeIdentifier(catalogName);
      query = pm.newQuery(MCatalog.class, "name == catname");
      query.declareParameters("java.lang.String catname");
      query.setUnique(true);
      MCatalog mCat = (MCatalog)query.execute(catalogName);
      pm.retrieve(mCat);
      committed = commitTransaction();
      return mCat;
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  private MCatalog catToMCat(Catalog cat) {
    MCatalog mCat = new MCatalog();
    mCat.setName(normalizeIdentifier(cat.getName()));
    if (cat.isSetDescription()) {
      mCat.setDescription(cat.getDescription());
    }
    mCat.setParameters(cat.getParameters());
    mCat.setLocationUri(cat.getLocationUri());
    mCat.setCreateTime(cat.getCreateTime());
    return mCat;
  }

  private Catalog mCatToCat(MCatalog mCat) {
    Catalog cat = new Catalog(mCat.getName(), mCat.getLocationUri());
    if (mCat.getDescription() != null) {
      cat.setDescription(mCat.getDescription());
    }
    if (mCat.getParameters() != null) {
      cat.setParameters(mCat.getParameters());
    }
    cat.setCreateTime(mCat.getCreateTime());
    return cat;
  }

  @Override
  public void createDatabase(Database db) throws InvalidObjectException, MetaException {
    boolean commited = false;
    MDatabase mdb = new MDatabase();
    assert db.getCatalogName() != null;
    mdb.setCatalogName(normalizeIdentifier(db.getCatalogName()));
    assert mdb.getCatalogName() != null;
    mdb.setName(db.getName().toLowerCase());
    mdb.setLocationUri(db.getLocationUri());
    mdb.setManagedLocationUri(db.getManagedLocationUri());
    mdb.setDescription(db.getDescription());
    mdb.setParameters(db.getParameters());
    mdb.setOwnerName(db.getOwnerName());
    mdb.setDataConnectorName(db.getConnector_name());
    mdb.setRemoteDatabaseName(db.getRemote_dbname());
    if (db.getType() == null) {
      mdb.setType(DatabaseType.NATIVE.name());
    } else {
      mdb.setType(db.getType().name());
    }
    PrincipalType ownerType = db.getOwnerType();
    mdb.setOwnerType((null == ownerType ? PrincipalType.USER.name() : ownerType.name()));
    mdb.setCreateTime(db.getCreateTime());
    try {
      openTransaction();
      pm.makePersistent(mdb);
      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, null);
    }
  }

  @SuppressWarnings("nls")
  @Override
  public MDatabase ensureGetMDatabase(String catName, String name) throws NoSuchObjectException {
    MDatabase mdb = null;
    boolean commited = false;
    Query query = null;
    try {
      openTransaction();
      name = normalizeIdentifier(name);
      catName = normalizeIdentifier(catName);
      query = pm.newQuery(MDatabase.class, "name == dbname && catalogName == catname");
      query.declareParameters("java.lang.String dbname, java.lang.String catname");
      query.setUnique(true);
      mdb = (MDatabase) query.execute(name, catName);
      pm.retrieve(mdb);
      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, query);
    }
    if (mdb == null) {
      throw new NoSuchObjectException("There is no database " + catName + "." + name);
    }
    return mdb;
  }

  @Override
  public Database getDatabase(String catalogName, String name) throws NoSuchObjectException {
    MetaException ex = null;
    Database db = null;
    try {
      db = getDatabaseInternal(catalogName, name);
    } catch (MetaException e) {
      // Signature restriction to NSOE, and NSOE being a flat exception prevents us from
      // setting the cause of the NSOE as the MetaException. We should not lose the info
      // we got here, but it's very likely that the MetaException is irrelevant and is
      // actually an NSOE message, so we should log it and throw an NSOE with the msg.
      ex = e;
    }
    if (db == null) {
      LOG.debug("Failed to get database {}.{}, returning NoSuchObjectException",
          catalogName, name, ex);
      final String errorMessage = (ex == null ? "" : (": " + ex.getMessage()));
      throw new NoSuchObjectException("database " + catalogName + "." + name + errorMessage);
    }
    return db;
  }

  public Database getDatabaseInternal(String catalogName, String name)
      throws MetaException, NoSuchObjectException {
    return new GetHelper<DatabaseName, Database>(createRawStoreBundle(),
        new DatabaseName(catalogName == null? getDefaultCatalog(conf) : catalogName, name)) {
      @Override
      protected String describeResult() {
        return "db details for db ".concat(argument.getDb());
      }

      @Override
      protected Database getSqlResult() throws MetaException {
        return directSql.getDatabase(normalizeIdentifier(argument.getCat()),
            normalizeIdentifier(argument.getDb()));
      }

      @Override
      protected Database getJdoResult() throws MetaException, NoSuchObjectException {
        return getJDODatabase(normalizeIdentifier(argument.getCat()),
            normalizeIdentifier(argument.getDb()));
      }
    }.run(false);
   }

  public Database getJDODatabase(String catName, String name) throws NoSuchObjectException {
    MDatabase mdb = null;
    boolean commited = false;
    try {
      openTransaction();
      mdb = ensureGetMDatabase(catName, name);
      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, null);
    }
    Database db = new Database();
    db.setName(mdb.getName());
    db.setDescription(mdb.getDescription());
    db.setParameters(convertMap(mdb.getParameters(), conf));
    db.setOwnerName(mdb.getOwnerName());
    String type = org.apache.commons.lang3.StringUtils.defaultIfBlank(mdb.getOwnerType(), null);
    PrincipalType principalType = (type == null) ? null : PrincipalType.valueOf(type);
    db.setOwnerType(principalType);
    if (mdb.getType().equalsIgnoreCase(DatabaseType.NATIVE.name())) {
      db.setType(DatabaseType.NATIVE);
    } else {
      db.setType(DatabaseType.REMOTE);
      db.setConnector_name(org.apache.commons.lang3.StringUtils.defaultIfBlank(mdb.getDataConnectorName(), null));
      db.setRemote_dbname(org.apache.commons.lang3.StringUtils.defaultIfBlank(mdb.getRemoteDatabaseName(), null));
    }
    db.setLocationUri(mdb.getLocationUri());
    db.setManagedLocationUri(org.apache.commons.lang3.StringUtils.defaultIfBlank(mdb.getManagedLocationUri(), null));
    db.setCatalogName(catName);
    db.setCreateTime(mdb.getCreateTime());
    return db;
  }

  /**
   * Alter the database object in metastore. Currently only the parameters
   * of the database or the owner can be changed.
   * @param dbName the database name
   * @param db the Hive Database object
   */
  @Override
  public boolean alterDatabase(String catName, String dbName, Database db)
    throws MetaException, NoSuchObjectException {

    MDatabase mdb = null;
    boolean committed = false;
    try {
      mdb = ensureGetMDatabase(catName, dbName);
      mdb.setParameters(db.getParameters());
      mdb.setOwnerName(db.getOwnerName());
      if (db.getOwnerType() != null) {
        mdb.setOwnerType(db.getOwnerType().name());
      }
      if (org.apache.commons.lang3.StringUtils.isNotBlank(db.getDescription())) {
        mdb.setDescription(db.getDescription());
      }
      if (org.apache.commons.lang3.StringUtils.isNotBlank(db.getLocationUri())) {
        mdb.setLocationUri(db.getLocationUri());
      }
      if (org.apache.commons.lang3.StringUtils.isNotBlank(db.getManagedLocationUri())) {
        mdb.setManagedLocationUri(db.getManagedLocationUri());
      }
      openTransaction();
      pm.makePersistent(mdb);
      committed = commitTransaction();
    } finally {
      rollbackAndCleanup(committed, null);
    }
    return committed;
  }

  @Override
  public boolean dropDatabase(String catName, String dbname)
      throws NoSuchObjectException, MetaException {
    boolean success = false;
    LOG.info("Dropping database {}.{} along with all tables", catName, dbname);
    dbname = normalizeIdentifier(dbname);
    catName = normalizeIdentifier(catName);
    try {
      openTransaction();

      // then drop the database
      MDatabase db = ensureGetMDatabase(catName, dbname);
      pm.retrieve(db);
      List<MDBPrivilege> dbGrants = unwrap(PrivilegeStore.class).listDatabaseGrants(catName, dbname, null);
      if (CollectionUtils.isNotEmpty(dbGrants)) {
        pm.deletePersistentAll(dbGrants);
      }
      pm.deletePersistent(db);
      success = commitTransaction();
    } catch (Exception e) {
      LOG.error("Failed to drop database", e);
      throw new MetaException(e.getMessage());
    } finally {
      rollbackAndCleanup(success, null);
    }
    return success;
  }

  @Override
  public List<String> getDatabases(String catName, String pattern) throws MetaException {
    if (pattern == null || pattern.equals("*")) {
      return getAllDatabases(catName);
    }
    boolean commited = false;
    List<String> databases = null;
    Query query = null;
    try {
      openTransaction();
      // Take the pattern and split it on the | to get all the composing
      // patterns
      StringBuilder filterBuilder = new StringBuilder();
      List<String> parameterVals = new ArrayList<>();
      appendSimpleCondition(filterBuilder, "catalogName", new String[] {catName}, parameterVals);
      appendPatternCondition(filterBuilder, "name", pattern, parameterVals);
      query = pm.newQuery(MDatabase.class, filterBuilder.toString());
      query.setResult("name");
      query.setOrdering("name ascending");
      Collection<String> names = (Collection<String>) query.executeWithArray(parameterVals.toArray(new String[0]));
      databases = new ArrayList<>(names);
      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, query);
    }
    return databases;
  }

  @Override
  public List<String> getAllDatabases(String catName) throws MetaException {
    boolean commited = false;
    List<String> databases = null;

    Query query = null;
    catName = normalizeIdentifier(catName);

    openTransaction();
    try {
      query = pm.newQuery("select name from org.apache.hadoop.hive.metastore.model.MDatabase " +
          "where catalogName == catname");
      query.declareParameters("java.lang.String catname");
      query.setResult("name");
      databases = new ArrayList<>((Collection<String>) query.execute(catName));
      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, query);
    }
    Collections.sort(databases);
    return databases;
  }

  @Override
  public List<Database> getDatabaseObjects(String catName, String pattern) throws MetaException {
    boolean commited = false;
    List<Database> databases = new ArrayList<>();
    Query query = null;
    catName = normalizeIdentifier(catName);
    try {
      openTransaction();
      StringBuilder filterBuilder = new StringBuilder();
      List<String> parameterVals = new ArrayList<>();
      appendSimpleCondition(filterBuilder, "catalogName", new String[]{catName}, parameterVals);
      if (!(pattern == null || pattern.equals("*"))) {
        appendPatternCondition(filterBuilder, "name", pattern, parameterVals);
      }
      query = pm.newQuery(MDatabase.class, filterBuilder.toString());
      query.setOrdering("name ascending");
      Collection<MDatabase> mDBs = (Collection<MDatabase>) query.executeWithArray(parameterVals.toArray(new String[0]));
      for (MDatabase mdb : mDBs) {
        databases.add(convertToDatabase(mdb));
      }
      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, query);
    }
    return databases;
  }

  private Database convertToDatabase(MDatabase mdb) {
    Database db = new Database();
    db.setName(mdb.getName());
    db.setDescription(mdb.getDescription());
    db.setParameters(convertMap(mdb.getParameters(), conf));
    db.setOwnerName(mdb.getOwnerName());
    String type = org.apache.commons.lang3.StringUtils.defaultIfBlank(mdb.getOwnerType(), null);
    PrincipalType principalType = (type == null) ? null : PrincipalType.valueOf(type);
    db.setOwnerType(principalType);
    if (mdb.getType().equalsIgnoreCase(DatabaseType.NATIVE.name())) {
      db.setType(DatabaseType.NATIVE);
      db.setLocationUri(mdb.getLocationUri());
      db.setManagedLocationUri(org.apache.commons.lang3.StringUtils.defaultIfBlank(mdb.getManagedLocationUri(), null));
    } else {
      db.setType(DatabaseType.REMOTE);
      db.setConnector_name(org.apache.commons.lang3.StringUtils.defaultIfBlank(mdb.getDataConnectorName(), null));
      db.setRemote_dbname(org.apache.commons.lang3.StringUtils.defaultIfBlank(mdb.getRemoteDatabaseName(), null));
    }
    db.setCatalogName(mdb.getCatalogName());
    db.setCreateTime(mdb.getCreateTime());
    return db;
  }

  @Override
  public void createDataConnector(DataConnector connector) throws InvalidObjectException, MetaException {
    boolean commited = false;
    try {
      openTransaction();
      pm.makePersistent(convert(connector));
      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, null);
    }
  }

  public static MDataConnector convert(DataConnector connector) {
    MDataConnector mDataConnector = new MDataConnector();
    mDataConnector.setName(connector.getName().toLowerCase());
    mDataConnector.setType(connector.getType());
    mDataConnector.setUrl(connector.getUrl());
    mDataConnector.setDescription(connector.getDescription());
    mDataConnector.setParameters(connector.getParameters());
    mDataConnector.setOwnerName(connector.getOwnerName());
    PrincipalType ownerType = connector.getOwnerType();
    mDataConnector.setOwnerType((null == ownerType ? PrincipalType.USER.name() : ownerType.name()));
    mDataConnector.setCreateTime(connector.getCreateTime());
    return mDataConnector;
  }

  @SuppressWarnings("nls")
  private MDataConnector getMDataConnector(String name) throws NoSuchObjectException {
    MDataConnector mdc = null;
    boolean commited = false;
    Query query = null;
    try {
      openTransaction();
      name = normalizeIdentifier(name);
      query = pm.newQuery(MDataConnector.class, "name == dcname");
      query.declareParameters("java.lang.String dcname");
      query.setUnique(true);
      mdc = (MDataConnector) query.execute(name);
      pm.retrieve(mdc);
      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, query);
    }
    if (mdc == null) {
      throw new NoSuchObjectException("There is no dataconnector " + name);
    }
    return mdc;
  }

  @Override
  public DataConnector getDataConnector(String name) throws NoSuchObjectException {
    MDataConnector mdc = null;
    boolean commited = false;
    try {
      openTransaction();
      mdc = getMDataConnector(name);
      commited = commitTransaction();
    } catch (NoSuchObjectException no) {
      throw new NoSuchObjectException("Dataconnector named " + name + " does not exist:" + no.getCause());
    } finally {
      rollbackAndCleanup(commited, null);
    }
    DataConnector connector = new DataConnector();
    connector.setName(mdc.getName());
    connector.setType(mdc.getType());
    connector.setUrl(mdc.getUrl());
    connector.setDescription(mdc.getDescription());
    connector.setParameters(convertMap(mdc.getParameters(), conf));
    connector.setOwnerName(mdc.getOwnerName());
    String type = org.apache.commons.lang3.StringUtils.defaultIfBlank(mdc.getOwnerType(), null);
    PrincipalType principalType = (type == null) ? null : PrincipalType.valueOf(type);
    connector.setOwnerType(principalType);
    connector.setCreateTime(mdc.getCreateTime());
    return connector;
  }

  @Override
  public List<String> getAllDataConnectorNames() throws MetaException {
    boolean commited = false;
    List<String> connectors = null;
    Query query = null;
    try {
      openTransaction();
      query = pm.newQuery(MDataConnector.class);
      query.setResult("name");
      query.setOrdering("name ascending");
      Collection<String> names = (Collection<String>) query.executeWithArray();
      connectors = new ArrayList<>(names);
      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, query);
    }
    return connectors;
  }

  /**
   * Alter the dataconnector object in metastore. Currently only the parameters
   * of the dataconnector or the owner can be changed.
   * @param dcName the dataconnector name
   * @param connector the Hive DataConnector object
   */
  @Override
  public boolean alterDataConnector(String dcName, DataConnector connector)
      throws MetaException, NoSuchObjectException {

    MDataConnector mdc = null;
    boolean committed = false;
    try {
      mdc = getMDataConnector(dcName);
      mdc.setUrl(connector.getUrl());
      mdc.setParameters(connector.getParameters());
      mdc.setOwnerName(connector.getOwnerName());
      if (connector.getOwnerType() != null) {
        mdc.setOwnerType(connector.getOwnerType().name());
      }
      if (org.apache.commons.lang3.StringUtils.isNotBlank(connector.getDescription())) {
        mdc.setDescription(connector.getDescription());
      }
      openTransaction();
      pm.makePersistent(mdc);
      committed = commitTransaction();
    } finally {
      rollbackAndCleanup(committed, null);
    }
    return committed;
  }

  @Override
  public boolean dropDataConnector(String dcname)
      throws NoSuchObjectException, MetaException {
    boolean success = false;
    LOG.info("Dropping dataconnector {} ", dcname);
    dcname = normalizeIdentifier(dcname);
    try {
      openTransaction();

      // then drop the dataconnector
      MDataConnector mdb = getMDataConnector(dcname);
      pm.retrieve(mdb);
      List<MDCPrivilege> dcGrants = unwrap(PrivilegeStore.class).listDataConnectorGrants(dcname, null);
      if (CollectionUtils.isNotEmpty(dcGrants)) {
        pm.deletePersistentAll(dcGrants);
      }
      pm.deletePersistent(mdb);
      success = commitTransaction();
    } catch (Exception e) {
      LOG.error("Failed to drop data connector", e);
      throw new MetaException(e.getMessage());
    } finally {
      rollbackAndCleanup(success, null);
    }
    return success;
  }

  private MType getMType(Type type) {
    List<MFieldSchema> fields = new ArrayList<>();
    if (type.getFields() != null) {
      for (FieldSchema field : type.getFields()) {
        fields.add(new MFieldSchema(field.getName(), field.getType(), field
            .getComment()));
      }
    }
    return new MType(type.getName(), type.getType1(), type.getType2(), fields);
  }

  private Type getType(MType mtype) {
    List<FieldSchema> fields = new ArrayList<>();
    if (mtype.getFields() != null) {
      for (MFieldSchema field : mtype.getFields()) {
        fields.add(new FieldSchema(field.getName(), field.getType(), field
            .getComment()));
      }
    }
    Type ret = new Type();
    ret.setName(mtype.getName());
    ret.setType1(mtype.getType1());
    ret.setType2(mtype.getType2());
    ret.setFields(fields);
    return ret;
  }

  @Override
  public boolean createType(Type type) {
    boolean success = false;
    MType mtype = getMType(type);
    boolean commited = false;
    try {
      openTransaction();
      pm.makePersistent(mtype);
      commited = commitTransaction();
      success = true;
    } finally {
      rollbackAndCleanup(commited, null);
    }
    return success;
  }

  @Override
  public Type getType(String typeName) {
    Type type = null;
    boolean commited = false;
    Query query = null;
    try {
      openTransaction();
      query = pm.newQuery(MType.class, "name == typeName");
      query.declareParameters("java.lang.String typeName");
      query.setUnique(true);
      MType mtype = (MType) query.execute(typeName.trim());
      if (mtype != null) {
        type = getType(mtype);
      }
      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, query);
    }
    return type;
  }

  @Override
  public boolean dropType(String typeName) {
    boolean success = false;
    Query query = null;
    try {
      openTransaction();
      query = pm.newQuery(MType.class, "name == typeName");
      query.declareParameters("java.lang.String typeName");
      query.setUnique(true);
      MType type = (MType) query.execute(typeName.trim());
      pm.retrieve(type);
      if (type != null) {
        pm.deletePersistent(type);
      }
      success = commitTransaction();
    } catch (JDOObjectNotFoundException e) {
      success = commitTransaction();
      LOG.debug("type not found {}", typeName, e);
    } finally {
      rollbackAndCleanup(success, query);
    }
    return success;
  }

  public static StringBuilder appendPatternCondition(StringBuilder builder,
      String fieldName, String elements, List<String> parameters) {
      elements = normalizeIdentifier(elements);
    return appendCondition(builder, fieldName, elements.split("\\|"), true, parameters);
  }

  public static StringBuilder appendSimpleCondition(StringBuilder builder,
      String fieldName, String[] elements, List<String> parameters) {
    return appendCondition(builder, fieldName, elements, false, parameters);
  }

  private static StringBuilder appendCondition(StringBuilder builder,
      String fieldName, String[] elements, boolean pattern, List<String> parameters) {
    if (builder.length() > 0) {
      builder.append(" && ");
    }
    builder.append(" (");
    int length = builder.length();
    for (String element : elements) {
      if (pattern) {
        element = element.replaceAll("\\*", ".*");
      }
      parameters.add(element);
      if (builder.length() > length) {
        builder.append(" || ");
      }
      builder.append(fieldName);
      if (pattern) {
        builder.append(".matches(").append(JDO_PARAM).append(parameters.size()).append(")");
      } else {
        builder.append(" == ").append(JDO_PARAM).append(parameters.size());
      }
    }
    builder.append(" )");
    return builder;
  }

  /** Makes shallow copy of a map to avoid DataNucleus mucking with our objects. */
  public static Map<String, String> convertMap(Map<String, String> dnMap, Configuration conf, GetPartitionsArgs... args) {
    Map<String, String> parameters = MetaStoreServerUtils.trimMapNulls(dnMap,
        MetastoreConf.getBoolVar(conf, ConfVars.ORM_RETRIEVE_MAPNULLS_AS_EMPTY_STRINGS));
    if (parameters != null && args != null && args.length == 1) {
      // Pattern matching in Java might be different from the one used by the metastore backends,
      // An underscore (_) in pattern stands for (matches) any single character;
      // a percent sign (%) matches any sequence of zero or more characters.
      // See TestGetPartitionsUsingProjectionAndFilterSpecs#testPartitionProjectionEmptySpec.
      Pattern includePatt = null;
      if (StringUtils.isNotBlank(args[0].getIncludeParamKeyPattern())) {
        includePatt = Optional.of(args[0].getIncludeParamKeyPattern()).map(regex ->
            Pattern.compile(regex.replaceAll("%", ".*").replaceAll("_", "."))).get();
      }
      Pattern excludePatt = null;
      if (StringUtils.isNotBlank(args[0].getExcludeParamKeyPattern())) {
        excludePatt = Optional.of(args[0].getExcludeParamKeyPattern()).map(regex ->
            Pattern.compile(regex.replaceAll("%", ".*").replaceAll("_", "."))).get();;
      }
      final Pattern includePattern = includePatt;
      final Pattern excludePattern = excludePatt;
      return parameters.entrySet().stream().filter(entry -> {
        boolean matches = true;
        if (includePattern != null) {
          matches &= includePattern.matcher(entry.getKey()).matches();
        }
        if (excludePattern != null) {
          matches &= !excludePattern.matcher(entry.getKey()).matches();
        }
        return matches;
      }).collect(Collectors.toMap(x -> x.getKey(), x -> x.getValue()));
    }
    return parameters;
  }

  public static Pair<Query, Map<String, String>> getPartQueryWithParams(
      PersistenceManager pm,
      String catName, String dbName, String tblName,
      List<String> partNames) {
    Query query = pm.newQuery();
    Map<String, String> params = new HashMap<>();
    String filterStr = getJDOFilterStrForPartitionNames(catName, dbName, tblName, partNames, params);
    query.setFilter(filterStr);
    LOG.debug(" JDOQL filter is {}", filterStr);
    query.declareParameters(makeParameterDeclarationString(params));
    return Pair.of(query, params);
  }

  public static String getJDOFilterStrForPartitionNames(String catName, String dbName, String tblName,
      List<String> partNames, Map params) {
    StringBuilder sb = new StringBuilder(
        "table.tableName == t1 && table.database.name == t2 &&" + " table.database.catalogName == t3 && (");
    params.put("t1", normalizeIdentifier(tblName));
    params.put("t2", normalizeIdentifier(dbName));
    params.put("t3", normalizeIdentifier(catName));
    int n = 0;
    for (Iterator<String> itr = partNames.iterator(); itr.hasNext(); ) {
      String pn = "p" + n;
      n++;
      String part = itr.next();
      params.put(pn, part);
      sb.append("partitionName == ").append(pn);
      sb.append(" || ");
    }
    sb.setLength(sb.length() - 4); // remove the last " || "
    sb.append(')');
    return sb.toString();
  }

  public static String makeParameterDeclarationString(Map<String, String> params) {
    //Create the parameter declaration string
    StringBuilder paramDecl = new StringBuilder();
    for (String key : params.keySet()) {
      paramDecl.append(", java.lang.String ").append(key);
    }
    return paramDecl.toString();
  }

  public static List<MFieldSchema> convertToMFieldSchemas(List<FieldSchema> keys) {
    List<MFieldSchema> mkeys = null;
    if (keys != null) {
      mkeys = new ArrayList<>(keys.size());
      for (FieldSchema part : keys) {
        mkeys.add(new MFieldSchema(part.getName().toLowerCase(),
            part.getType(), part.getComment()));
      }
    }
    return mkeys;
  }

  public static SerDeInfo convertToSerDeInfo(MSerDeInfo ms, Configuration conf, boolean allowNull)
      throws MetaException {
    if (ms == null) {
      if (allowNull) {
        return null;
      }
      throw new MetaException("Invalid SerDeInfo object");
    }
    SerDeInfo serde =
        new SerDeInfo(ms.getName(), ms.getSerializationLib(), convertMap(ms.getParameters(), conf));
    if (ms.getDescription() != null) {
      serde.setDescription(ms.getDescription());
    }
    if (ms.getSerializerClass() != null) {
      serde.setSerializerClass(ms.getSerializerClass());
    }
    if (ms.getDeserializerClass() != null) {
      serde.setDeserializerClass(ms.getDeserializerClass());
    }
    if (ms.getSerdeType() > 0) {
      serde.setSerdeType(SerdeType.findByValue(ms.getSerdeType()));
    }
    return serde;
  }

  public static MSerDeInfo convertToMSerDeInfo(SerDeInfo ms) throws MetaException {
    if (ms == null) {
      throw new MetaException("Invalid SerDeInfo object");
    }
    return new MSerDeInfo(ms.getName(), ms.getSerializationLib(), ms.getParameters(),
        ms.getDescription(), ms.getSerializerClass(), ms.getDeserializerClass(),
        ms.getSerdeType() == null ? 0 : ms.getSerdeType().getValue());
  }

  /**
   * Given a list of model field schemas, create a new model column descriptor.
   * @param cols the columns the column descriptor contains
   * @return a new column descriptor db-backed object
   */
  public static MColumnDescriptor createNewMColumnDescriptor(List<MFieldSchema> cols) {
    if (cols == null) {
      return null;
    }
    return new MColumnDescriptor(cols);
  }

  /**
   * Verifies that the stats JSON string is unchanged for alter table (txn stats).
   * @return Error message with the details of the change, or null if the value has not changed.
   */
  public static String verifyStatsChangeCtx(String fullTableName, Map<String, String> oldP, Map<String, String> newP,
                                            long writeId, String validWriteIds, boolean isColStatsChange) {
    if (validWriteIds != null && writeId > 0) {
      return null; // We have txn context.
    }

    if (!StatsSetupConst.areBasicStatsUptoDate(newP)) {
      // The validWriteIds can be absent, for example, in case of Impala alter.
      // If the new value is invalid, then we don't care, let the alter operation go ahead.
      return null;
    }

    String oldVal = oldP == null ? null : oldP.get(StatsSetupConst.COLUMN_STATS_ACCURATE);
    String newVal = newP == null ? null : newP.get(StatsSetupConst.COLUMN_STATS_ACCURATE);
    if (StringUtils.equalsIgnoreCase(oldVal, newVal)) {
      if (!isColStatsChange) {
        return null; // No change in col stats or parameters => assume no change.
      }
    }

    // Some change to the stats state is being made; it can only be made with a write ID.
    return "Cannot change stats state for a transactional table " + fullTableName + " without " +
            "providing the transactional write state for verification (new write ID " +
            writeId + ", valid write IDs " + validWriteIds + "; current state " + oldVal + "; new" +
            " state " + newVal;
  }

  // TODO: move to somewhere else
  public static boolean isCurrentStatsValidForTheQuery(
      Map<String, String> statsParams, long statsWriteId, String queryValidWriteIdList,
      boolean isCompleteStatsWriter) throws MetaException {

    // Note: can be changed to debug/info to verify the calls.
    LOG.debug("isCurrentStatsValidForTheQuery with stats write ID {}; query {}; writer: {} params {}",
        statsWriteId, queryValidWriteIdList, isCompleteStatsWriter, statsParams);
    // return true since the stats does not seem to be transactional.
    if (statsWriteId < 1) {
      return true;
    }
    // This COLUMN_STATS_ACCURATE(CSA) state checking also includes the case that the stats is
    // written by an aborted transaction but TXNS has no entry for the transaction
    // after compaction. Don't check for a complete stats writer - it may replace invalid stats.
    if (!isCompleteStatsWriter && !StatsSetupConst.areBasicStatsUptoDate(statsParams)) {
      return false;
    }

    if (queryValidWriteIdList != null) { // Can be null when stats are being reset to invalid.
      ValidWriteIdList list4TheQuery = ValidReaderWriteIdList.fromValue(queryValidWriteIdList);
      // Just check if the write ID is valid. If it's valid (i.e. we are allowed to see it),
      // that means it cannot possibly be a concurrent write. If it's not valid (we are not
      // allowed to see it), that means it's either concurrent or aborted, same thing for us.
      if (list4TheQuery.isWriteIdValid(statsWriteId)) {
        return true;
      }
      // Updater is also allowed to overwrite stats from aborted txns, as long as they are not concurrent.
      if (isCompleteStatsWriter && list4TheQuery.isWriteIdAborted(statsWriteId)) {
        return true;
      }
    }

    return false;
  }
  
  @Override
  public String getMetastoreDbUuid() throws MetaException {
    String ret = getGuidFromDB();
    if(ret != null) {
      return ret;
    }
    return createDbGuidAndPersist();
  }

  private String createDbGuidAndPersist() throws MetaException {
    boolean success = false;
    Query query = null;
    try {
      openTransaction();
      MMetastoreDBProperties prop = new MMetastoreDBProperties();
      prop.setPropertykey("guid");
      final String guid = UUID.randomUUID().toString();
      LOG.debug("Attempting to add a guid {} for the metastore db", guid);
      prop.setPropertyValue(guid);
      prop.setDescription("Metastore DB GUID generated on "
          + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
      pm.makePersistent(prop);
      success = commitTransaction();
      if (success) {
        LOG.info("Metastore db guid {} created successfully", guid);
        return guid;
      }
    } catch (Exception e) {
      LOG.warn("Metastore db guid creation failed", e);
    } finally {
      rollbackAndCleanup(success, query);
    }
    // it possible that some other HMS instance could have created the guid
    // at the same time due which this instance could not create a guid above
    // in such case return the guid already generated
    final String guid = getGuidFromDB();
    if (guid == null) {
      throw new MetaException("Unable to create or fetch the metastore database uuid");
    }
    return guid;
  }

  private String getGuidFromDB() throws MetaException {
    boolean success = false;
    Query query = null;
    try {
      openTransaction();
      query = pm.newQuery(MMetastoreDBProperties.class, PTYARG_EQ_KEY);
      query.declareParameters(PTYPARAM_STR_KEY);
      Collection<MMetastoreDBProperties> names = (Collection<MMetastoreDBProperties>) query.execute("guid");
      List<String> uuids = new ArrayList<>();
      for (Iterator<MMetastoreDBProperties> i = names.iterator(); i.hasNext();) {
        String uuid = i.next().getPropertyValue();
        LOG.debug("Found guid {}", uuid);
        uuids.add(uuid);
      }
      success = commitTransaction();
      if(uuids.size() > 1) {
        throw new MetaException("Multiple uuids found");
      }
      if(!uuids.isEmpty()) {
        LOG.debug("Returning guid of metastore db : {}", uuids.get(0));
        return uuids.get(0);
      }
    } finally {
      rollbackAndCleanup(success, query);
    }
    LOG.warn("Guid for metastore db not found");
    return null;
  }

  public boolean runInTransaction(Runnable exec) {
    boolean success = false;
    try {
      if (openTransaction()) {
        exec.run();
        success = commitTransaction();
      }
    } catch (Exception e) {
      LOG.warn("Metastore operation failed", e);
    } finally {
      rollbackAndCleanup(success, null);
    }
    return success;
  }

  public boolean dropProperties(String key) {
    boolean success = false;
    Query<MMetastoreDBProperties> query = null;
    try {
      if (openTransaction()) {
        query = pm.newQuery(MMetastoreDBProperties.class, PTYARG_EQ_KEY);
        query.declareParameters(PTYPARAM_STR_KEY);
        @SuppressWarnings("unchecked")
        Collection<MMetastoreDBProperties> properties = (Collection<MMetastoreDBProperties>) query.execute(key);
        if (!properties.isEmpty()) {
          pm.deletePersistentAll(properties);
        }
        success = commitTransaction();
      }
    } catch (Exception e) {
      LOG.warn("Metastore property drop failed", e);
    } finally {
      rollbackAndCleanup(success, query);
    }
    return success;
  }


  public MMetastoreDBProperties putProperties(String key, String value, String description,  byte[] content) {
    boolean success = false;
    try {
      if (openTransaction()) {
        //pm.currentTransaction().setOptimistic(false);
        // fetch first to determine new vs update
        MMetastoreDBProperties properties = doFetchProperties(key, null);
        final boolean newInstance;
        if (properties == null) {
          newInstance = true;
          properties = new MMetastoreDBProperties();
          properties.setPropertykey(key);
        } else {
          newInstance = false;
        }
        properties.setDescription(description);
        properties.setPropertyValue(value);
        properties.setPropertyContent(content);
        LOG.debug("Attempting to add property {} for the metastore db", key);
        properties.setDescription("Metastore property "
            + (newInstance ? "created" : "updated")
            + " " + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
        if (newInstance) {
          pm.makePersistent(properties);
        }
        success = commitTransaction();
        if (success) {
          LOG.info("Metastore property {} created successfully", key);
          return properties;
        }
      }
    } finally {
      rollbackAndCleanup(success, null);
    }
    return null;
  }


  public boolean renameProperties(String mapKey, String newKey) {
    boolean success = false;
    Query<MMetastoreDBProperties> query = null;
    try {
      LOG.debug("Attempting to rename property {} to {} for the metastore db", mapKey, newKey);
      if (openTransaction()) {
        // ensure the target is clear;
        // query is cleaned up in finally block
        query = pm.newQuery(MMetastoreDBProperties.class, PTYARG_EQ_KEY);
        query.declareParameters(PTYPARAM_STR_KEY);
        query.setUnique(true);
        MMetastoreDBProperties properties = (MMetastoreDBProperties) query.execute(newKey);
        if (properties != null) {
          return false;
        }
        // ensure we got a source
        properties = (MMetastoreDBProperties) query.execute(mapKey);
        if (properties == null) {
          return false;
        }
        byte[] content = properties.getPropertyContent();
        String value = properties.getPropertyValue();
        // remove source from persistent storage
        pm.deletePersistent(properties);
        // make it persist with new key
        MMetastoreDBProperties newProperties = new MMetastoreDBProperties();
        // update description
        newProperties.setDescription("Metastore property renamed from " + mapKey + " to " + newKey
            + " " + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
        // change key
        newProperties.setPropertykey(newKey);
        newProperties.setPropertyValue(value);
        newProperties.setPropertyContent(content);
        pm.makePersistent(newProperties);
        // commit
        success = commitTransaction();
        if (success) {
          LOG.info("Metastore property {} renamed {} successfully", mapKey, newKey);
          return true;
        }
      }
    } finally {
      rollbackAndCleanup(success, query);
    }
    return false;
  }

  private <T> T doFetchProperties(String key, java.util.function.Function<MMetastoreDBProperties, T> transform) {
    try(QueryWrapper query = new QueryWrapper(pm.newQuery(MMetastoreDBProperties.class, PTYARG_EQ_KEY))) {
      query.declareParameters(PTYPARAM_STR_KEY);
      query.setUnique(true);
      MMetastoreDBProperties properties = (MMetastoreDBProperties) query.execute(key);
      if (properties != null) {
        return (T) (transform != null? transform.apply(properties) : properties);
      }
    }
    return null;
  }

  public <T> T fetchProperties(String key, java.util.function.Function<MMetastoreDBProperties, T> transform) {
    boolean success = false;
    T properties = null;
    try {
      if (openTransaction()) {
        properties = doFetchProperties(key, transform);
        success = commitTransaction();
      }
    } finally {
      rollbackAndCleanup(success, null);
    }
    return properties;
  }

  public <T> Map<String, T> selectProperties(String key, java.util.function.Function<MMetastoreDBProperties, T> transform) {
    boolean success = false;
    Query<MMetastoreDBProperties> query = null;
    Map<String, T> results = null;
    try {
      if (openTransaction()) {
        Collection<MMetastoreDBProperties> properties;
        if (key == null || key.isEmpty()) {
          query = pm.newQuery(MMetastoreDBProperties.class);
          properties = (Collection<MMetastoreDBProperties>) query.execute();
        } else {
          query = pm.newQuery(MMetastoreDBProperties.class, "this.propertyKey.startsWith(key)");
          query.declareParameters(PTYPARAM_STR_KEY);
          properties = (Collection<MMetastoreDBProperties>) query.execute(key);
        }
        pm.retrieveAll(properties);
        if (!properties.isEmpty()) {
          results = new TreeMap<String, T>();
          for(MMetastoreDBProperties ptys : properties) {
            T t = (T) (transform != null? transform.apply(ptys) : ptys);
            if (t != null) {
              results.put(ptys.getPropertykey(), t);
            }
          }
        }
        success = commitTransaction();
      }
    } finally {
      rollbackAndCleanup(success, query);
    }
    return results;
  }

  @Override
  public long cleanupEvents() {
    boolean commited = false;
    Query query = null;
    long delCnt;
    LOG.debug("Begin executing cleanupEvents");
    Long expiryTime =
        MetastoreConf.getTimeVar(getConf(), ConfVars.EVENT_EXPIRY_DURATION, TimeUnit.MILLISECONDS);
    Long curTime = System.currentTimeMillis();
    try {
      openTransaction();
      query = pm.newQuery(MPartitionEvent.class, "curTime - eventTime > expiryTime");
      query.declareParameters("java.lang.Long curTime, java.lang.Long expiryTime");
      delCnt = query.deletePersistentAll(curTime, expiryTime);
      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, query);
      LOG.debug("Done executing cleanupEvents");
    }
    return delCnt;
  }

  // compare hive version and metastore version
  @Override
  public void verifySchema() throws MetaException {
    // If the schema version is already checked, then go ahead and use this metastore
    if (isSchemaVerified.get()) {
      return;
    }
    checkSchema();
  }

  public static void setSchemaVerified(boolean val) {
    isSchemaVerified.set(val);
  }

  private synchronized void checkSchema() throws MetaException {
    // recheck if it got verified by another thread while we were waiting
    if (isSchemaVerified.get()) {
      return;
    }

    boolean strictValidation = MetastoreConf.getBoolVar(getConf(), ConfVars.SCHEMA_VERIFICATION);
    // read the schema version stored in metastore db
    String dbSchemaVer = getMetaStoreSchemaVersion();
    // version of schema for this version of hive
    IMetaStoreSchemaInfo metastoreSchemaInfo = MetaStoreSchemaInfoFactory.get(getConf());
    String hiveSchemaVer = metastoreSchemaInfo.getHiveSchemaVersion();

    String user = StringUtils.defaultString(System.getenv("USER"), "UNKNOWN");
    String hostName = "UNKNOWN";
    try {
      hostName = InetAddress.getLocalHost().getHostAddress();
    } catch (IOException e) {
      LOG.debug("Fail to get the address of the local host", e);
    }
    if (dbSchemaVer == null) {
      if (strictValidation) {
        throw new MetaException("Version information not found in metastore.");
      } else {
        LOG.warn("Version information not found in metastore. {} is not " +
          "enabled so recording the schema version {}", ConfVars.SCHEMA_VERIFICATION,
            hiveSchemaVer);
        setMetaStoreSchemaVersion(hiveSchemaVer, "Set by MetaStore " + user + "@" + hostName);
      }
    } else {
      if (metastoreSchemaInfo.isVersionCompatible(hiveSchemaVer, dbSchemaVer)) {
        LOG.debug("Found expected HMS version of {}", dbSchemaVer);
      } else {
        // metastore schema version is different than Hive distribution needs
        if (strictValidation) {
          throw new MetaException("Hive Schema version " + hiveSchemaVer +
              " does not match metastore's schema version " + dbSchemaVer +
              " Metastore is not upgraded or corrupt");
        } else {
          LOG.error("Version information found in metastore differs {} " +
              "from expected schema version {}. Schema verification is disabled {}",
              dbSchemaVer, hiveSchemaVer, ConfVars.SCHEMA_VERIFICATION);
          setMetaStoreSchemaVersion(hiveSchemaVer, "Set by MetaStore " + user + "@" + hostName);
        }
      }
    }
    isSchemaVerified.set(true);
  }

  // load the schema version stored in metastore db
  @Override
  public String getMetaStoreSchemaVersion() throws MetaException {

    MVersionTable mSchemaVer;
    try {
      mSchemaVer = getMSchemaVersion();
    } catch (NoSuchObjectException e) {
      return null;
    }
    return mSchemaVer.getSchemaVersion();
  }

  private MVersionTable getMSchemaVersion() throws NoSuchObjectException, MetaException {
    boolean committed = false;
    Query query = null;
    List<MVersionTable> mVerTables = new ArrayList<>();
    try {
      openTransaction();
      query = pm.newQuery(MVersionTable.class);
      try {
        mVerTables = (List<MVersionTable>) query.execute();
        pm.retrieveAll(mVerTables);
      } catch (JDODataStoreException e) {
        if (e.getCause() instanceof MissingTableException) {
          throw new MetaException("Version table not found. " + "The metastore is not upgraded to "
              + MetaStoreSchemaInfoFactory.get(getConf()).getHiveSchemaVersion());
        } else {
          throw e;
        }
      }
      committed = commitTransaction();
      if (mVerTables.isEmpty()) {
        throw new NoSuchObjectException("No matching version found");
      }
      if (mVerTables.size() > 1) {
        String msg = "Metastore contains multiple versions (" + mVerTables.size() + ") ";
        for (MVersionTable version : mVerTables) {
          msg +=
              "[ version = " + version.getSchemaVersion() + ", comment = "
                  + version.getVersionComment() + " ] ";
        }
        throw new MetaException(msg.trim());
      }
      return mVerTables.get(0);
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  @Override
  public void setMetaStoreSchemaVersion(String schemaVersion, String comment) throws MetaException {
    MVersionTable mSchemaVer;
    boolean commited = false;
    boolean recordVersion =
      MetastoreConf.getBoolVar(getConf(), ConfVars.SCHEMA_VERIFICATION_RECORD_VERSION);
    if (!recordVersion) {
      LOG.warn("setMetaStoreSchemaVersion called but recording version is disabled: " +
        "version = {}, comment = {}", schemaVersion, comment);
      return;
    }
    LOG.warn("Setting metastore schema version in db to {}", schemaVersion);

    try {
      mSchemaVer = getMSchemaVersion();
    } catch (NoSuchObjectException e) {
      // if the version doesn't exist, then create it
      mSchemaVer = new MVersionTable();
    }

    mSchemaVer.setSchemaVersion(schemaVersion);
    mSchemaVer.setVersionComment(comment);
    try {
      openTransaction();
      pm.makePersistent(mSchemaVer);
      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, null);
    }
  }

  private void debugLog(final String message) {
    if (LOG.isDebugEnabled()) {
      if (LOG.isTraceEnabled()) {
        LOG.debug("{}", message, new Exception("Debug Dump Stack Trace (Not an Exception)"));
      } else {
        LOG.debug("{}", message);
      }
    }
  }

  private Function convertToFunction(MFunction mfunc) {
    if (mfunc == null) {
      return null;
    }

    Function func = new Function(mfunc.getFunctionName(),
        mfunc.getDatabase().getName(),
        mfunc.getClassName(),
        mfunc.getOwnerName(),
        PrincipalType.valueOf(mfunc.getOwnerType()),
        mfunc.getCreateTime(),
        FunctionType.findByValue(mfunc.getFunctionType()),
        convertToResourceUriList(mfunc.getResourceUris()));
    func.setCatName(mfunc.getDatabase().getCatalogName());
    return func;
  }

  private List<Function> convertToFunctions(List<MFunction> mfuncs) {
    if (mfuncs == null) {
      return null;
    }
    List<Function> functions = new ArrayList<>();
    for (MFunction mfunc : mfuncs) {
      functions.add(convertToFunction(mfunc));
    }
    return functions;
  }

  private MFunction convertToMFunction(Function func) throws InvalidObjectException {
    if (func == null) {
      return null;
    }

    MDatabase mdb = null;
    String catName = func.isSetCatName() ? func.getCatName() : getDefaultCatalog(conf);
    try {
      mdb = ensureGetMDatabase(catName, func.getDbName());
    } catch (NoSuchObjectException e) {
      LOG.error("Database does not exist", e);
      throw new InvalidObjectException("Database " + func.getDbName() + " doesn't exist.");
    }

    return new MFunction(normalizeIdentifier(func.getFunctionName()),
        mdb,
        func.getClassName(),
        func.getOwnerName(),
        func.getOwnerType().name(),
        func.getCreateTime(),
        func.getFunctionType().getValue(),
        convertToMResourceUriList(func.getResourceUris()));
  }

  private List<ResourceUri> convertToResourceUriList(List<MResourceUri> mresourceUriList) {
    List<ResourceUri> resourceUriList = null;
    if (mresourceUriList != null) {
      resourceUriList = new ArrayList<>(mresourceUriList.size());
      for (MResourceUri mres : mresourceUriList) {
        resourceUriList.add(
            new ResourceUri(ResourceType.findByValue(mres.getResourceType()), mres.getUri()));
      }
    }
    return resourceUriList;
  }

  private List<MResourceUri> convertToMResourceUriList(List<ResourceUri> resourceUriList) {
    List<MResourceUri> mresourceUriList = null;
    if (resourceUriList != null) {
      mresourceUriList = new ArrayList<>(resourceUriList.size());
      for (ResourceUri res : resourceUriList) {
        mresourceUriList.add(new MResourceUri(res.getResourceType().getValue(), res.getUri()));
      }
    }
    return mresourceUriList;
  }

  @Override
  public void createFunction(Function func) throws InvalidObjectException, MetaException {
    boolean committed = false;
    try {
      openTransaction();
      MFunction mfunc = convertToMFunction(func);
      pm.makePersistent(mfunc);
      committed = commitTransaction();
    } finally {
      rollbackAndCleanup(committed, null);
    }
  }

  @Override
  public void alterFunction(String catName, String dbName, String funcName, Function newFunction)
      throws InvalidObjectException, MetaException {
    boolean success = false;
    try {
      String newFuncCat = newFunction.isSetCatName() ? newFunction.getCatName() :
          getDefaultCatalog(conf);
      if (!newFuncCat.equalsIgnoreCase(catName)) {
        throw new InvalidObjectException("You cannot move a function between catalogs");
      }
      openTransaction();
      catName = normalizeIdentifier(catName);
      funcName = normalizeIdentifier(funcName);
      dbName = normalizeIdentifier(dbName);
      MFunction newf = convertToMFunction(newFunction);
      if (newf == null) {
        throw new InvalidObjectException("new function is invalid");
      }

      MFunction oldf = getMFunction(catName, dbName, funcName);
      if (oldf == null) {
        throw new MetaException("function " + funcName + " doesn't exist");
      }

      // For now only alter name, owner, class name, type
      oldf.setFunctionName(normalizeIdentifier(newf.getFunctionName()));
      oldf.setDatabase(newf.getDatabase());
      oldf.setOwnerName(newf.getOwnerName());
      oldf.setOwnerType(newf.getOwnerType());
      oldf.setClassName(newf.getClassName());
      oldf.setFunctionType(newf.getFunctionType());

      // commit the changes
      success = commitTransaction();
    } finally {
      rollbackAndCleanup(success, null);
    }
  }

  @Override
  public void dropFunction(String catName, String dbName, String funcName) throws MetaException,
  NoSuchObjectException, InvalidObjectException, InvalidInputException {
    boolean success = false;
    try {
      openTransaction();
      MFunction mfunc = getMFunction(catName, dbName, funcName);
      pm.retrieve(mfunc);
      if (mfunc != null) {
        // TODO: When function privileges are implemented, they should be deleted here.
        pm.deletePersistentAll(mfunc);
      }
      success = commitTransaction();
    } finally {
      rollbackAndCleanup(success, null);
    }
  }

  private MFunction getMFunction(String catName, String db, String function) {
    MFunction mfunc = null;
    boolean commited = false;
    Query query = null;
    try {
      openTransaction();
      catName = normalizeIdentifier(catName);
      db = normalizeIdentifier(db);
      function = normalizeIdentifier(function);
      query = pm.newQuery(MFunction.class,
          "functionName == function && database.name == db && database.catalogName == catName");
      query.declareParameters("java.lang.String function, java.lang.String db, java.lang.String catName");
      query.setUnique(true);
      mfunc = (MFunction) query.execute(function, db, catName);
      pm.retrieve(mfunc);
      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, query);
    }
    return mfunc;
  }

  @Override
  public Function getFunction(String catName, String dbName, String funcName) throws MetaException {
    boolean commited = false;
    Function func = null;
    Query query = null;
    try {
      openTransaction();
      func = convertToFunction(getMFunction(catName, dbName, funcName));
      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, query);
    }
    return func;
  }

  @Override
  public List<Function> getAllFunctions(String catName) throws MetaException {
    try {
      return getFunctionsInternal(catName);
    } catch (NoSuchObjectException e) {
      throw new RuntimeException(e);
    }
  }

  protected List<Function> getFunctionsInternal(String catalogName)
      throws MetaException, NoSuchObjectException {
    return new GetListHelper<String, Function>(createRawStoreBundle(), catalogName) {
      @Override
      protected List<Function> getSqlResult() throws MetaException {
        return directSql.getFunctions(catalogName);
      }
      @Override
      protected List<Function> getJdoResult() throws MetaException {
        try {
          return getAllFunctionsViaJDO(catalogName);
        } catch (Exception e) {
          LOG.error("Failed to convert to functions", e);
          throw new MetaException(e.getMessage());
        }
      }
    }.run(false);
  }

  private List<Function> getAllFunctionsViaJDO(String catName) {
    boolean commited = false;
    Query query = null;
    try {
      openTransaction();
      catName = normalizeIdentifier(catName);
      query = pm.newQuery(MFunction.class, "database.catalogName == catName");
      query.declareParameters("java.lang.String catName");
      List<MFunction> allFunctions = (List<MFunction>) query.execute(catName);
      pm.retrieveAll(allFunctions);
      commited = commitTransaction();
      return convertToFunctions(allFunctions);
    } finally {
      rollbackAndCleanup(commited, query);
    }
  }

  @Override
  public <T> List<T> getFunctionsRequest(String catName, String dbName, String pattern,
      boolean isReturnNames) throws MetaException {
    boolean commited = false;
    Query query = null;
    try {
      openTransaction();
      dbName = normalizeIdentifier(dbName);
      // Take the pattern and split it on the | to get all the composing
      // patterns
      List<String> parameterVals = new ArrayList<>();
      StringBuilder filterBuilder = new StringBuilder();
      appendSimpleCondition(filterBuilder, "database.name", new String[] { dbName }, parameterVals);
      appendSimpleCondition(filterBuilder, "database.catalogName", new String[] {catName}, parameterVals);
      if(pattern != null) {
        appendPatternCondition(filterBuilder, "functionName", pattern, parameterVals);
      }
      query = pm.newQuery(MFunction.class, filterBuilder.toString());
      if (isReturnNames) {
        query.setResult("functionName");
      }
      query.setOrdering("functionName ascending");
      List<T> result;
      if (!isReturnNames) {
        List<MFunction> functionList =
            (List<MFunction>) query.executeWithArray(parameterVals.toArray(new String[0]));
        pm.retrieveAll(functionList);
        result = (List<T>) convertToFunctions(functionList);
      } else {
        List<String> functionList = (List<String>) query.executeWithArray(parameterVals.toArray(new String[0]));
        result = (List<T>) new ArrayList<>(functionList);
      }
      commited = commitTransaction();
      return result;
    } finally {
      rollbackAndCleanup(commited, query);
    }
  }

  @Override
  public void createOrUpdateStoredProcedure(StoredProcedure proc) throws NoSuchObjectException, MetaException {
    boolean committed = false;
    MStoredProc mProc;
    Query query = null;
    String catName = normalizeIdentifier(proc.getCatName());
    String dbName = normalizeIdentifier(proc.getDbName());
    MDatabase db = ensureGetMDatabase(catName, dbName);
    try {
      openTransaction();
      query = storedProcQuery();
      mProc = (MStoredProc) query.execute(proc.getName(), dbName, catName);
      pm.retrieve(mProc);
      if (mProc == null) { // create new
        mProc = new MStoredProc();
        MStoredProc.populate(mProc, proc, db);
        pm.makePersistent(mProc);
      } else { // update existing
        MStoredProc.populate(mProc, proc, db);
      }
      committed = commitTransaction();
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  @Override
  public StoredProcedure getStoredProcedure(String catName, String db, String name) throws MetaException {
    MStoredProc proc = getMStoredProcedure(catName, db, name);
    return proc == null ? null : convertToStoredProc(catName, proc);
  }

  private MStoredProc getMStoredProcedure(String catName, String db, String procName) {
    MStoredProc proc;
    catName = normalizeIdentifier(catName);
    db = normalizeIdentifier(db);
    boolean committed = false;
    Query query = null;
    try {
      openTransaction();
      query = storedProcQuery();
      proc = (MStoredProc) query.execute(procName, db, catName);
      pm.retrieve(proc);
      committed = commitTransaction();
    } finally {
      rollbackAndCleanup(committed, query);
    }
    return proc;
  }

  private Query storedProcQuery() {
    Query query = pm.newQuery(MStoredProc.class,
            "name == procName && database.name == db && database.catalogName == catName");
    query.declareParameters("java.lang.String procName, java.lang.String db, java.lang.String catName");
    query.setUnique(true);
    return query;
  }

  private Query findPackageQuery() {
    Query query = pm.newQuery(MPackage.class,
            "name == packageName && database.name == db && database.catalogName == catName");
    query.declareParameters("java.lang.String packageName, java.lang.String db, java.lang.String catName");
    query.setUnique(true);
    return query;
  }

  private StoredProcedure convertToStoredProc(String catName, MStoredProc proc) {
    return new StoredProcedure(
            proc.getName(),
            proc.getDatabase().getName(),
            catName,
            proc.getOwner(),
            proc.getSource());
  }

  @Override
  public void dropStoredProcedure(String catName, String dbName, String funcName) throws MetaException {
    boolean success = false;
    try {
      openTransaction();
      MStoredProc proc = getMStoredProcedure(catName, dbName, funcName);
      pm.retrieve(proc);
      if (proc != null) {
        pm.deletePersistentAll(proc);
      }
      success = commitTransaction();
    } finally {
      rollbackAndCleanup(success, null);
    }
  }

  @Override
  public List<String> getAllStoredProcedures(ListStoredProcedureRequest request) {
    boolean committed = false;
    Query query = null;
    final String catName = normalizeIdentifier(request.getCatName());
    final String dbName = request.isSetDbName() ? normalizeIdentifier(request.getDbName()) : null;
    List<String> names;
    try {
      openTransaction();
      if (request.isSetDbName()) {
        query = pm.newQuery("SELECT name FROM org.apache.hadoop.hive.metastore.model.MStoredProc " +
                "WHERE database.catalogName == catName && database.name == db");
        query.declareParameters("java.lang.String catName, java.lang.String db");
        query.setResult("name");
        names = new ArrayList<>((Collection<String>) query.execute(catName, dbName));
      } else {
        query = pm.newQuery("SELECT name FROM org.apache.hadoop.hive.metastore.model.MStoredProc " +
                "WHERE database.catalogName == catName");
        query.declareParameters("java.lang.String catName");
        query.setResult("name");
        names = new ArrayList<>((Collection<String>) query.execute(catName));
      }
      committed = commitTransaction();
    } finally {
      rollbackAndCleanup(committed, query);
    }
    return names;
  }

  @Override
  public void addPackage(AddPackageRequest request) throws NoSuchObjectException, MetaException {
    boolean committed = false;
    MPackage mPkg;
    Query query = null;
    String catName = normalizeIdentifier(request.getCatName());
    String dbName = normalizeIdentifier(request.getDbName());
    MDatabase db = ensureGetMDatabase(catName, dbName);
    try {
      openTransaction();
      query = findPackageQuery();
      mPkg = (MPackage) query.execute(request.getPackageName(), dbName, catName);
      pm.retrieve(mPkg);
      if (mPkg == null) { // create new
        mPkg = new MPackage();
        MPackage.populate(mPkg, db, request);
        pm.makePersistent(mPkg);
      } else { // update existing
        MPackage.populate(mPkg, db, request);
      }
      committed = commitTransaction();
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  @Override
  public Package findPackage(GetPackageRequest request) {
    MPackage mPkg = findMPackage(request.getCatName(), request.getDbName(), request.getPackageName());
    return mPkg == null ? null : mPkg.toPackage();
  }

  public List<String> listPackages(ListPackageRequest request) {
    boolean committed = false;
    Query query = null;
    final String catName = normalizeIdentifier(request.getCatName());
    final String dbName = request.isSetDbName() ? normalizeIdentifier(request.getDbName()) : null;
    List<String> names;
    try {
      openTransaction();
      if (request.isSetDbName()) {
        query = pm.newQuery("SELECT name FROM org.apache.hadoop.hive.metastore.model.MPackage " +
                "WHERE database.catalogName == catName && database.name == db");
        query.declareParameters("java.lang.String catName, java.lang.String db");
        query.setResult("name");
        names = new ArrayList<>((Collection<String>) query.execute(catName, dbName));
      } else {
        query = pm.newQuery("SELECT name FROM org.apache.hadoop.hive.metastore.model.MPackage " +
                "WHERE database.catalogName == catName");
        query.declareParameters("java.lang.String catName");
        query.setResult("name");
        names = new ArrayList<>((Collection<String>) query.execute(catName));
      }
      committed = commitTransaction();
    } finally {
      rollbackAndCleanup(committed, query);
    }
    return names;
  }

  public void dropPackage(DropPackageRequest request) {
    boolean success = false;
    try {
      openTransaction();
      MPackage proc = findMPackage(request.getCatName(), request.getDbName(), request.getPackageName());
      pm.retrieve(proc);
      if (proc != null) {
        pm.deletePersistentAll(proc);
      }
      success = commitTransaction();
    } finally {
      rollbackAndCleanup(success, null);
    }
  }

  private MPackage findMPackage(String catName, String db, String packageName) {
    MPackage pkg;
    catName = normalizeIdentifier(catName);
    db = normalizeIdentifier(db);
    boolean committed = false;
    Query query = null;
    try {
      openTransaction();
      query = findPackageQuery();
      pkg = (MPackage) query.execute(packageName, db, catName);
      pm.retrieve(pkg);
      committed = commitTransaction();
    } finally {
      rollbackAndCleanup(committed, query);
    }
    return pkg;
  }

  @Override
  public void createISchema(ISchema schema) throws AlreadyExistsException, MetaException,
      NoSuchObjectException {
    boolean committed = false;
    MISchema mSchema = convertToMISchema(schema);
    try {
      openTransaction();
      if (getMISchema(schema.getCatName(), schema.getDbName(), schema.getName()) != null) {
        throw new AlreadyExistsException("Schema with name " + schema.getDbName() + "." +
            schema.getName() + " already exists");
      }
      pm.makePersistent(mSchema);
      committed = commitTransaction();
    } finally {
      rollbackAndCleanup(committed, null);
    }
  }

  @Override
  public void alterISchema(ISchemaName schemaName, ISchema newSchema)
      throws NoSuchObjectException, MetaException {
    boolean committed = false;
    try {
      openTransaction();
      MISchema oldMSchema = getMISchema(schemaName.getCatName(), schemaName.getDbName(), schemaName.getSchemaName());
      if (oldMSchema == null) {
        throw new NoSuchObjectException("Schema " + schemaName + " does not exist");
      }

      // Don't support changing name or type
      oldMSchema.setCompatibility(newSchema.getCompatibility().getValue());
      oldMSchema.setValidationLevel(newSchema.getValidationLevel().getValue());
      oldMSchema.setCanEvolve(newSchema.isCanEvolve());
      if (newSchema.isSetSchemaGroup()) {
        oldMSchema.setSchemaGroup(newSchema.getSchemaGroup());
      }
      if (newSchema.isSetDescription()) {
        oldMSchema.setDescription(newSchema.getDescription());
      }
      committed = commitTransaction();
    } finally {
      rollbackAndCleanup(committed, null);
    }
  }

  @Override
  public ISchema getISchema(ISchemaName schemaName) throws MetaException {
    boolean committed = false;
    try {
      openTransaction();
      ISchema schema = convertToISchema(getMISchema(schemaName.getCatName(), schemaName.getDbName(),
          schemaName.getSchemaName()));
      committed = commitTransaction();
      return schema;
    } finally {
      rollbackAndCleanup(committed, null);
    }
  }

  private MISchema getMISchema(String catName, String dbName, String name) {
    try (QueryWrapper query = new QueryWrapper(pm.newQuery(MISchema.class,
        "name == schemaName && db.name == dbname && db.catalogName == cat"))) {
      name = normalizeIdentifier(name);
      dbName = normalizeIdentifier(dbName);
      catName = normalizeIdentifier(catName);
      query.declareParameters(
          "java.lang.String schemaName, java.lang.String dbname, java.lang.String cat");
      query.setUnique(true);
      MISchema mSchema = (MISchema)query.execute(name, dbName, catName);
      pm.retrieve(mSchema);
      return mSchema;
    }
  }

  @Override
  public void dropISchema(ISchemaName schemaName) throws NoSuchObjectException, MetaException {
    boolean committed = false;
    try {
      openTransaction();
      MISchema mSchema = getMISchema(schemaName.getCatName(), schemaName.getDbName(), schemaName.getSchemaName());
      if (mSchema != null) {
        pm.deletePersistentAll(mSchema);
      } else {
        throw new NoSuchObjectException("Schema " + schemaName + " does not exist");
      }
      committed = commitTransaction();
    } finally {
      rollbackAndCleanup(committed, null);
    }
  }

  @Override
  public void addSchemaVersion(SchemaVersion schemaVersion)
      throws AlreadyExistsException, NoSuchObjectException, MetaException {
    boolean committed = false;
    MSchemaVersion mSchemaVersion = convertToMSchemaVersion(schemaVersion);
    try {
      openTransaction();
      // Make sure it doesn't already exist
      if (getMSchemaVersion(schemaVersion.getSchema().getCatName(), schemaVersion.getSchema().getDbName(),
          schemaVersion.getSchema().getSchemaName(), schemaVersion.getVersion()) != null) {
        throw new AlreadyExistsException("Schema name " + schemaVersion.getSchema() +
            " version " + schemaVersion.getVersion() + " already exists");
      }
      // Make sure the referenced Schema exists
      if (getMISchema(schemaVersion.getSchema().getCatName(), schemaVersion.getSchema().getDbName(),
          schemaVersion.getSchema().getSchemaName()) == null) {
        throw new NoSuchObjectException("Schema " + schemaVersion.getSchema() + " does not exist");
      }
      pm.makePersistent(mSchemaVersion);
      committed = commitTransaction();
    } finally {
      rollbackAndCleanup(committed, null);
    }
  }

  @Override
  public void alterSchemaVersion(SchemaVersionDescriptor version, SchemaVersion newVersion)
      throws NoSuchObjectException, MetaException {
    boolean committed = false;
    try {
      openTransaction();
      MSchemaVersion oldMSchemaVersion = getMSchemaVersion(version.getSchema().getCatName(),
          version.getSchema().getDbName(), version.getSchema().getSchemaName(), version.getVersion());
      if (oldMSchemaVersion == null) {
        throw new NoSuchObjectException("No schema version " + version + " exists");
      }

      // We only support changing the SerDe mapping and the state.
      if (newVersion.isSetSerDe()) {
        oldMSchemaVersion.setSerDe(convertToMSerDeInfo(newVersion.getSerDe()));
      }
      if (newVersion.isSetState()) {
        oldMSchemaVersion.setState(newVersion.getState().getValue());
      }
      committed = commitTransaction();
    } finally {
      rollbackAndCleanup(committed, null);
    }
  }

  @Override
  public SchemaVersion getSchemaVersion(SchemaVersionDescriptor version) throws MetaException {
    boolean committed = false;
    try {
      openTransaction();
      SchemaVersion schemaVersion = convertToSchemaVersion(getMSchemaVersion(
          version.getSchema().getCatName(), version.getSchema().getDbName(),
          version.getSchema().getSchemaName(), version.getVersion()));
      committed = commitTransaction();
      return schemaVersion;
    } finally {
      rollbackAndCleanup(committed, null);
    }
  }

  private MSchemaVersion getMSchemaVersion(String catName, String dbName, String schemaName, int version) {
    try (QueryWrapper query = new QueryWrapper(pm.newQuery(MSchemaVersion.class,
        "iSchema.name == schemaName && iSchema.db.name == dbName &&" +
            "iSchema.db.catalogName == cat && version == schemaVersion"))) {
      dbName = normalizeIdentifier(dbName);
      schemaName = normalizeIdentifier(schemaName);
      query.declareParameters( "java.lang.String schemaName, java.lang.String dbName," +
          "java.lang.String cat, java.lang.Integer schemaVersion");
      query.setUnique(true);
      MSchemaVersion mSchemaVersion =
          (MSchemaVersion)query.executeWithArray(schemaName, dbName, catName, version);
      pm.retrieve(mSchemaVersion);
      if (mSchemaVersion != null) {
        pm.retrieveAll(mSchemaVersion.getCols());
        if (mSchemaVersion.getSerDe() != null) {
          pm.retrieve(mSchemaVersion.getSerDe());
        }
      }
      return mSchemaVersion;
    }
  }

  @Override
  public SchemaVersion getLatestSchemaVersion(ISchemaName schemaName) throws MetaException {
    boolean committed = false;
    Query query = null;
    try {
      openTransaction();
      String name = normalizeIdentifier(schemaName.getSchemaName());
      String dbName = normalizeIdentifier(schemaName.getDbName());
      String catName = normalizeIdentifier(schemaName.getCatName());
      query = pm.newQuery(MSchemaVersion.class,
          "iSchema.name == schemaName && iSchema.db.name == dbName && iSchema.db.catalogName == cat");
      query.declareParameters("java.lang.String schemaName, java.lang.String dbName, " +
          "java.lang.String cat");
      query.setUnique(true);
      query.setOrdering("version descending");
      query.setRange(0, 1);
      MSchemaVersion mSchemaVersion = (MSchemaVersion)query.execute(name, dbName, catName);
      pm.retrieve(mSchemaVersion);
      if (mSchemaVersion != null) {
        pm.retrieveAll(mSchemaVersion.getCols());
        if (mSchemaVersion.getSerDe() != null) {
          pm.retrieve(mSchemaVersion.getSerDe());
        }
      }
      SchemaVersion version = mSchemaVersion == null ? null : convertToSchemaVersion(mSchemaVersion);
      committed = commitTransaction();
      return version;
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  @Override
  public List<SchemaVersion> getAllSchemaVersion(ISchemaName schemaName) throws MetaException {
    boolean committed = false;
    Query query = null;
    try {
      openTransaction();
      String name = normalizeIdentifier(schemaName.getSchemaName());
      String dbName = normalizeIdentifier(schemaName.getDbName());
      String catName = normalizeIdentifier(schemaName.getCatName());
      query = pm.newQuery(MSchemaVersion.class, "iSchema.name == schemaName &&" +
          "iSchema.db.name == dbName && iSchema.db.catalogName == cat");
      query.declareParameters("java.lang.String schemaName, java.lang.String dbName," +
          " java.lang.String cat");
      query.setOrdering("version descending");
      List<MSchemaVersion> mSchemaVersions = query.setParameters(name, dbName, catName).executeList();
      pm.retrieveAll(mSchemaVersions);
      if (mSchemaVersions == null || mSchemaVersions.isEmpty()) {
        return null;
      }
      List<SchemaVersion> schemaVersions = new ArrayList<>(mSchemaVersions.size());
      for (MSchemaVersion mSchemaVersion : mSchemaVersions) {
        pm.retrieveAll(mSchemaVersion.getCols());
        if (mSchemaVersion.getSerDe() != null) {
          pm.retrieve(mSchemaVersion.getSerDe());
        }
        schemaVersions.add(convertToSchemaVersion(mSchemaVersion));
      }
      committed = commitTransaction();
      return schemaVersions;
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  @Override
  public List<SchemaVersion> getSchemaVersionsByColumns(String colName, String colNamespace,
                                                        String type) throws MetaException {
    if (colName == null && colNamespace == null) {
      // Don't allow a query that returns everything, it will blow stuff up.
      throw new MetaException("You must specify column name or column namespace, else your query " +
          "may be too large");
    }
    boolean committed = false;
    Query query = null;
    try {
      openTransaction();
      if (colName != null) {
        colName = normalizeIdentifier(colName);
      }
      if (type != null) {
        type = normalizeIdentifier(type);
      }
      Map<String, String> parameters = new HashMap<>(3);
      StringBuilder sql = new StringBuilder("select SCHEMA_VERSION_ID from " +
          "SCHEMA_VERSION, COLUMNS_V2 where SCHEMA_VERSION.CD_ID = COLUMNS_V2.CD_ID ");
      if (colName != null) {
        sql.append("and COLUMNS_V2.COLUMN_NAME = :colName ");
        parameters.put("colName", colName);
      }
      if (colNamespace != null) {
        sql.append("and COLUMNS_V2.COMMENT = :colComment ");
        parameters.put("colComment", colNamespace);
      }
      if (type != null) {
        sql.append("and COLUMNS_V2.TYPE_NAME = :colType ");
        parameters.put("colType", type);
      }
      if (LOG.isDebugEnabled()) {
        LOG.debug("getSchemaVersionsByColumns going to execute query {}", sql);
        LOG.debug("With parameters");
        for (Map.Entry<String, String> p : parameters.entrySet()) {
          LOG.debug(p.getKey() + " : " + p.getValue());
        }
      }
      query = pm.newQuery("javax.jdo.query.SQL", sql.toString());
      query.setClass(MSchemaVersion.class);
      List<MSchemaVersion> mSchemaVersions = query.setNamedParameters(parameters).executeList();
      if (mSchemaVersions == null || mSchemaVersions.isEmpty()) {
        return Collections.emptyList();
      }
      pm.retrieveAll(mSchemaVersions);
      List<SchemaVersion> schemaVersions = new ArrayList<>(mSchemaVersions.size());
      for (MSchemaVersion mSchemaVersion : mSchemaVersions) {
        pm.retrieveAll(mSchemaVersion.getCols());
        if (mSchemaVersion.getSerDe() != null) {
          pm.retrieve(mSchemaVersion.getSerDe());
        }
        schemaVersions.add(convertToSchemaVersion(mSchemaVersion));
      }
      committed = commitTransaction();
      return schemaVersions;
    } finally {
      rollbackAndCleanup(committed, query);
    }

  }

  @Override
  public void dropSchemaVersion(SchemaVersionDescriptor version) throws NoSuchObjectException,
      MetaException {
    boolean committed = false;
    try {
      openTransaction();
      MSchemaVersion mSchemaVersion = getMSchemaVersion(version.getSchema().getCatName(),
          version.getSchema().getDbName(),
          version.getSchema().getSchemaName(), version.getVersion());
      if (mSchemaVersion != null) {
        pm.deletePersistentAll(mSchemaVersion);
      } else {
        throw new NoSuchObjectException("Schema version " + version + "does not exist");
      }
      committed = commitTransaction();
    } finally {
      rollbackAndCleanup(committed, null);
    }
  }

  @Override
  public SerDeInfo getSerDeInfo(String serDeName) throws NoSuchObjectException, MetaException {
    boolean committed = false;
    try {
      openTransaction();
      MSerDeInfo mSerDeInfo = getMSerDeInfo(serDeName);
      if (mSerDeInfo == null) {
        throw new NoSuchObjectException("No SerDe named " + serDeName);
      }
      SerDeInfo serde = convertToSerDeInfo(mSerDeInfo, conf, false);
      committed = commitTransaction();
      return serde;
    } finally {
      rollbackAndCleanup(committed, null);
    }
  }

  private MSerDeInfo getMSerDeInfo(String serDeName) {
    try (QueryWrapper query = new QueryWrapper(pm.newQuery(MSerDeInfo.class, "name == serDeName"))) {
      query.declareParameters("java.lang.String serDeName");
      query.setUnique(true);
      MSerDeInfo mSerDeInfo = (MSerDeInfo) query.execute(serDeName);
      pm.retrieve(mSerDeInfo);
      return mSerDeInfo;
    }
  }

  @Override
  public void addSerde(SerDeInfo serde) throws AlreadyExistsException, MetaException {
    boolean committed = false;
    try {
      openTransaction();
      if (getMSerDeInfo(serde.getName()) != null) {
        throw new AlreadyExistsException("Serde with name " + serde.getName() + " already exists");
      }
      MSerDeInfo mSerde = convertToMSerDeInfo(serde);
      pm.makePersistent(mSerde);
      committed = commitTransaction();
    } finally {
      rollbackAndCleanup(committed, null);
    }

  }

  private MISchema convertToMISchema(ISchema schema) throws NoSuchObjectException {
    return new MISchema(schema.getSchemaType().getValue(),
                        normalizeIdentifier(schema.getName()),
                        ensureGetMDatabase(schema.getCatName(), schema.getDbName()),
                        schema.getCompatibility().getValue(),
                        schema.getValidationLevel().getValue(),
                        schema.isCanEvolve(),
                        schema.isSetSchemaGroup() ? schema.getSchemaGroup() : null,
                        schema.isSetDescription() ? schema.getDescription() : null);
  }

  private ISchema convertToISchema(MISchema mSchema) {
    if (mSchema == null) {
      return null;
    }
    ISchema schema = new ISchema(SchemaType.findByValue(mSchema.getSchemaType()),
                                 mSchema.getName(),
                                 mSchema.getDb().getCatalogName(),
                                 mSchema.getDb().getName(),
                                 SchemaCompatibility.findByValue(mSchema.getCompatibility()),
                                 SchemaValidation.findByValue(mSchema.getValidationLevel()),
                                 mSchema.getCanEvolve());
    if (mSchema.getDescription() != null) {
      schema.setDescription(mSchema.getDescription());
    }
    if (mSchema.getSchemaGroup() != null) {
      schema.setSchemaGroup(mSchema.getSchemaGroup());
    }
    return schema;
  }

  private MSchemaVersion convertToMSchemaVersion(SchemaVersion schemaVersion) throws MetaException {
    return new MSchemaVersion(getMISchema(
        normalizeIdentifier(schemaVersion.getSchema().getCatName()),
        normalizeIdentifier(schemaVersion.getSchema().getDbName()),
        normalizeIdentifier(schemaVersion.getSchema().getSchemaName())),
        schemaVersion.getVersion(),
        schemaVersion.getCreatedAt(),
        createNewMColumnDescriptor(convertToMFieldSchemas(schemaVersion.getCols())),
        schemaVersion.isSetState() ? schemaVersion.getState().getValue() : 0,
        schemaVersion.isSetDescription() ? schemaVersion.getDescription() : null,
        schemaVersion.isSetSchemaText() ? schemaVersion.getSchemaText() : null,
        schemaVersion.isSetFingerprint() ? schemaVersion.getFingerprint() : null,
        schemaVersion.isSetName() ? schemaVersion.getName() : null,
        schemaVersion.isSetSerDe() ? convertToMSerDeInfo(schemaVersion.getSerDe()) : null);
  }

  private SchemaVersion convertToSchemaVersion(MSchemaVersion mSchemaVersion) throws MetaException {
    if (mSchemaVersion == null) {
      return null;
    }
    SchemaVersion schemaVersion = new SchemaVersion(
        new ISchemaName(mSchemaVersion.getiSchema().getDb().getCatalogName(),
            mSchemaVersion.getiSchema().getDb().getName(), mSchemaVersion.getiSchema().getName()),
        mSchemaVersion.getVersion(),
        mSchemaVersion.getCreatedAt(),
        convertToFieldSchemas(mSchemaVersion.getCols().getCols()));
    if (mSchemaVersion.getState() > 0) {
      schemaVersion.setState(SchemaVersionState.findByValue(mSchemaVersion.getState()));
    }
    if (mSchemaVersion.getDescription() != null) {
      schemaVersion.setDescription(mSchemaVersion.getDescription());
    }
    if (mSchemaVersion.getSchemaText() != null) {
      schemaVersion.setSchemaText(mSchemaVersion.getSchemaText());
    }
    if (mSchemaVersion.getFingerprint() != null) {
      schemaVersion.setFingerprint(mSchemaVersion.getFingerprint());
    }
    if (mSchemaVersion.getName() != null) {
      schemaVersion.setName(mSchemaVersion.getName());
    }
    if (mSchemaVersion.getSerDe() != null) {
      schemaVersion.setSerDe(convertToSerDeInfo(mSchemaVersion.getSerDe(), conf, false));
    }
    return schemaVersion;
  }

  /**
   * This is a cleanup method which is used to rollback a active transaction
   * if the success flag is false and close the associated Query object. This method is used
   * internally and visible for testing purposes only
   * @param success Rollback the current active transaction if false
   * @param query Query object which needs to be closed
   */
  @VisibleForTesting
  protected void rollbackAndCleanup(boolean success, Query query) {
    try {
      if (!success) {
        rollbackTransaction();
      }
    } finally {
      if (query != null) {
        query.closeAll();
      }
    }
  }

  @Override
  public ScheduledQueryPollResponse scheduledQueryPoll(ScheduledQueryPollRequest request) throws MetaException {
    ensureScheduledQueriesEnabled();
    boolean commited = false;
    ScheduledQueryPollResponse ret = new ScheduledQueryPollResponse();
    Query q = null;
    try {
      openTransaction();
      q = pm.newQuery(MScheduledQuery.class,
          "nextExecution <= now && enabled && clusterNamespace == ns && activeExecution == null");
      q.setSerializeRead(true);
      q.declareParameters("java.lang.Integer now, java.lang.String ns");
      q.setOrdering("nextExecution");
      int now = (int) (System.currentTimeMillis() / 1000);
      List<MScheduledQuery> results = (List<MScheduledQuery>) q.execute(now, request.getClusterNamespace());
      if (results == null || results.isEmpty()) {
        return new ScheduledQueryPollResponse();
      }
      MScheduledQuery schq = results.get(0);
      schq.setNextExecution(computeNextExecutionTime(schq.getSchedule()));

      MScheduledExecution execution = new MScheduledExecution();
      execution.setScheduledQuery(schq);
      execution.setState(QueryState.INITED);
      execution.setStartTime(now);
      execution.setLastUpdateTime(now);
      schq.setActiveExecution(execution);
      pm.makePersistent(execution);
      pm.makePersistent(schq);
      ObjectStoreTestHook.onScheduledQueryPoll();
      commited = commitTransaction();
      ret.setScheduleKey(schq.getScheduleKey());
      ret.setQuery("/* schedule: " + schq.getScheduleName() + " */" + schq.getQuery());
      ret.setUser(schq.getUser());
      int executionId = ((IntIdentity) pm.getObjectId(execution)).getKey();
      ret.setExecutionId(executionId);
    } catch (JDOException e) {
      LOG.debug("Caught jdo exception; exclusive", e);
      commited = false;
    } finally {
      rollbackAndCleanup(commited, q);
      return commited ? ret : new ScheduledQueryPollResponse();
    }
  }

  @Override
  public void scheduledQueryProgress(ScheduledQueryProgressInfo info) throws InvalidOperationException, MetaException {
    ensureScheduledQueriesEnabled();
    boolean commited = false;
    try {
      openTransaction();
      MScheduledExecution execution = pm.getObjectById(MScheduledExecution.class, info.getScheduledExecutionId());
      if (!validateStateChange(execution.getState(), info.getState())) {
        throw new InvalidOperationException("Invalid state change: " + execution.getState() + "=>" + info.getState());
      }
      execution.setState(info.getState());
      if (info.isSetExecutorQueryId()) {
        execution.setExecutorQueryId(info.getExecutorQueryId());
      }
      if (info.isSetErrorMessage()) {
        execution.setErrorMessage(abbreviateErrorMessage(info.getErrorMessage(), 1000));
      }

      switch (info.getState()) {
      case INITED:
      case EXECUTING:
        execution.setLastUpdateTime((int) (System.currentTimeMillis() / 1000));
        break;
      case FAILED:
      case FINISHED:
      case TIMED_OUT:
        execution.setEndTime((int) (System.currentTimeMillis() / 1000));
        execution.setLastUpdateTime(null);
        execution.getScheduledQuery().setActiveExecution(null);
        break;
      default:
        throw new InvalidOperationException("invalid state: " + info.getState());
      }
      pm.makePersistent(execution);

      processScheduledQueryPolicies(info);

      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, null);
    }
  }

  private void processScheduledQueryPolicies(ScheduledQueryProgressInfo info) throws MetaException {
    if (info.getState() != QueryState.FAILED && info.getState() != QueryState.TIMED_OUT) {
      return;
    }
    int autoDisableCount = MetastoreConf.getIntVar(conf, ConfVars.SCHEDULED_QUERIES_AUTODISABLE_COUNT);
    int skipCount = MetastoreConf.getIntVar(conf, ConfVars.SCHEDULED_QUERIES_SKIP_OPPORTUNITIES_AFTER_FAILURES);

    int lastN = Math.max(autoDisableCount, skipCount);
    if (lastN <= 0) {
      // disabled
      return;
    }

    boolean commited = false;
    Query query = null;
    try {
      openTransaction();

      MScheduledExecution lastExecution = pm.getObjectById(MScheduledExecution.class, info.getScheduledExecutionId());
      MScheduledQuery schq = lastExecution.getScheduledQuery();

      query = pm.newQuery(MScheduledExecution.class);
      query.setFilter("scheduledQuery == currentSchedule");
      query.setOrdering("endTime descending, scheduledExecutionId descending");
      query.declareParameters("MScheduledQuery currentSchedule");
      query.setRange(0, lastN);
      List<MScheduledExecution> list = (List<MScheduledExecution>) query.execute(schq);

      int failureCount=0;
      for(int i=0;i<list.size();i++) {
        if (list.get(i).getState() != QueryState.FAILED && list.get(i).getState() != QueryState.TIMED_OUT) {
          break;
        }
        failureCount++;
      }

      if (autoDisableCount > 0 && autoDisableCount <= failureCount) {
        LOG.info("Disabling {} after {} consequtive failures", schq.getScheduleKey(), autoDisableCount);
        schq.setEnabled(false);
        int now = (int) (System.currentTimeMillis() / 1000);
        MScheduledExecution execution = new MScheduledExecution();
        execution.setScheduledQuery(schq);
        execution.setState(QueryState.AUTO_DISABLED);
        execution.setStartTime(now);
        execution.setEndTime(now);
        execution.setLastUpdateTime(now);
        execution.setErrorMessage(String.format("Disabling query after {} consequtive failures", autoDisableCount));
        pm.makePersistent(execution);
      }
      if (skipCount > 0) {
        int n = Math.min(skipCount, failureCount) - 1;
        Integer scheduledTime = schq.getNextExecution();
        for (int i = 0; i < n; i++) {
          if (scheduledTime != null) {
            scheduledTime = computeNextExecutionTime(schq.getSchedule(), scheduledTime);
          }
        }
        if (scheduledTime != null) {
          schq.setNextExecution(scheduledTime);
        }
      }
      commited = commitTransaction();
    } catch (InvalidInputException e) {
      throw new MetaException("Unexpected InvalidInputException: " + e.getMessage());
    } finally {
      rollbackAndCleanup(commited, query);
    }
  }

  /**
   * Abbreviates the error message to the given size.
   *
   * There might be error messages which may also contain a stack trace.
   */
  private String abbreviateErrorMessage(String errorMessage, int maxLength) {
    if (errorMessage.length() < maxLength) {
      return errorMessage;
    }
    String[] parts = errorMessage.split("\n", 2);
    return StringUtils.abbreviate(parts[0], maxLength);
  }

  @Override
  public void addReplicationMetrics(ReplicationMetricList replicationMetricList) {
    boolean commited = false;
    try {
      openTransaction();
      List<MReplicationMetrics> mReplicationMetricsList = new ArrayList<>();
      for (ReplicationMetrics replicationMetric : replicationMetricList.getReplicationMetricList()) {
        MReplicationMetrics mReplicationMetrics;
        try {
          mReplicationMetrics = pm.getObjectById(MReplicationMetrics.class,
            replicationMetric.getScheduledExecutionId());
        } catch (JDOObjectNotFoundException e) {
          mReplicationMetrics = new MReplicationMetrics();
          mReplicationMetrics.setDumpExecutionId(replicationMetric.getDumpExecutionId());
          mReplicationMetrics.setScheduledExecutionId(replicationMetric.getScheduledExecutionId());
          mReplicationMetrics.setPolicy(replicationMetric.getPolicy());
          mReplicationMetrics.setStartTime((int) (System.currentTimeMillis()/1000));
        }
        if (!StringUtils.isEmpty(replicationMetric.getMetadata())) {
          if (replicationMetric.getMetadata().length() > RM_METADATA_COL_WIDTH) {
            mReplicationMetrics.setProgress("RM_Metadata limit exceeded to " + replicationMetric.getMetadata().length());
          } else {
            mReplicationMetrics.setMetadata(replicationMetric.getMetadata());
          }
        }
        if (!StringUtils.isEmpty(replicationMetric.getProgress())) {
          // Check for the limit of RM_PROGRESS Column.
          if ((dbType.isORACLE() && replicationMetric.getProgress().length() > ORACLE_DB_MAX_COL_WIDTH)
              || replicationMetric.getProgress().length() > RM_PROGRESS_COL_WIDTH) {
            mReplicationMetrics.setProgress("RM_Progress limit exceeded to " + replicationMetric.getProgress().length());
          } else {
            mReplicationMetrics.setProgress(replicationMetric.getProgress());
          }
        }
        mReplicationMetrics.setMessageFormat(replicationMetric.getMessageFormat());
        mReplicationMetricsList.add(mReplicationMetrics);
      }
      pm.makePersistentAll(mReplicationMetricsList);
      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, null);
    }
  }

  @Override
  public ReplicationMetricList getReplicationMetrics(GetReplicationMetricsRequest replicationMetricsRequest) {
    boolean committed = false;
    try {
      openTransaction();
      ReplicationMetricList replicationMetrics = null;
      if (replicationMetricsRequest.isSetPolicy()) {
        replicationMetrics = getMReplicationMetrics(replicationMetricsRequest.getPolicy());
      } else if (replicationMetricsRequest.isSetScheduledExecutionId()) {
        replicationMetrics = getMReplicationMetrics(replicationMetricsRequest.getScheduledExecutionId());
      }
      committed = commitTransaction();
      return replicationMetrics;
    } finally {
      rollbackAndCleanup(committed, null);
    }
  }

  @Override
  public int deleteReplicationMetrics(int maxRetainSecs) {
    if (maxRetainSecs < 0) {
      LOG.debug("replication metrics deletion is disabled");
      return 0;
    }
    boolean committed = false;
    Query q = null;
    try {
      openTransaction();
      int maxCreateTime = (int) ((System.currentTimeMillis() / 1000) - maxRetainSecs);
      q = pm.newQuery(MReplicationMetrics.class);
      q.setFilter("startTime <= maxCreateTime");
      q.declareParameters("long maxCreateTime");
      long deleted = q.deletePersistentAll(maxCreateTime);
      committed = commitTransaction();
      return (int) deleted;
    } finally {
      rollbackAndCleanup(committed, q);
    }
  }

  private ReplicationMetricList getMReplicationMetrics(String policy) {
    ReplicationMetricList ret = new ReplicationMetricList();
    if (StringUtils.isEmpty(policy)) {
      return ret;
    }
    try (QueryWrapper query = new QueryWrapper(pm.newQuery(MReplicationMetrics.class, "policy == policyParam"))) {
      query.declareParameters("java.lang.String policyParam");
      query.setOrdering("scheduledExecutionId descending");
      List<MReplicationMetrics> list = (List<MReplicationMetrics>) query.execute(policy);
      List<ReplicationMetrics> returnList = new ArrayList<>();
      for (MReplicationMetrics mReplicationMetric : list) {
        pm.retrieve(mReplicationMetric);
        returnList.add(MReplicationMetrics.toThrift(mReplicationMetric));
      }
      ret.setReplicationMetricList(returnList);
      return ret;
    }
  }

  private ReplicationMetricList getMReplicationMetrics(long scheduledExecutionId) {
    ReplicationMetricList ret = new ReplicationMetricList();
    if (scheduledExecutionId < 0) {
      return ret;
    }
    try (QueryWrapper query = new QueryWrapper(pm.newQuery(MReplicationMetrics.class,
        "scheduledExecutionId == scheduledExecutionIdParam"))) {
      query.declareParameters("java.lang.Long scheduledExecutionIdParam");
      query.setOrdering("scheduledExecutionId descending");
      List<MReplicationMetrics> list = (List<MReplicationMetrics>) query.execute(scheduledExecutionId);
      List<ReplicationMetrics> returnList = new ArrayList<>();
      for (MReplicationMetrics mReplicationMetric : list) {
        pm.retrieve(mReplicationMetric);
        returnList.add(MReplicationMetrics.toThrift(mReplicationMetric));
      }
      ret.setReplicationMetricList(returnList);
      return ret;
    }
  }

  private void ensureScheduledQueriesEnabled() throws MetaException {
    if (!MetastoreConf.getBoolVar(conf, ConfVars.SCHEDULED_QUERIES_ENABLED)) {
      throw new MetaException(
          "Scheduled query request processing is disabled via " + ConfVars.SCHEDULED_QUERIES_ENABLED.getVarname());
    }
  }

  private boolean validateStateChange(QueryState from, QueryState to) {
    switch (from) {
    case INITED:
      return to != QueryState.INITED;
    case EXECUTING:
      return to == QueryState.FINISHED
          || to == QueryState.EXECUTING
          || to == QueryState.FAILED
          || to == QueryState.TIMED_OUT;
    default:
      return false;
    }
  }

  private Integer computeNextExecutionTime(String schedule) throws InvalidInputException {
    ZonedDateTime now = ZonedDateTime.now();
    return computeNextExecutionTime(schedule, now);
  }

  private Integer computeNextExecutionTime(String schedule, Integer time) throws InvalidInputException {
    ZonedDateTime now = ZonedDateTime.ofInstant(Instant.ofEpochSecond(time), ZoneId.systemDefault());
    return computeNextExecutionTime(schedule, now);
  }

  private Integer computeNextExecutionTime(String schedule, ZonedDateTime time) throws InvalidInputException {
    CronType cronType = CronType.QUARTZ;

    CronDefinition cronDefinition = CronDefinitionBuilder.instanceDefinitionFor(cronType);
    CronParser parser = new CronParser(cronDefinition);

    // Get date for last execution
    try {
      ExecutionTime executionTime = ExecutionTime.forCron(parser.parse(schedule));
      Optional<ZonedDateTime> nextExecution = executionTime.nextExecution(time);
      if (!nextExecution.isPresent()) {
        // no valid next execution time.
        return null;
      }
      return (int) nextExecution.get().toEpochSecond();
    } catch (IllegalArgumentException iae) {
      String message = "Invalid " + cronType + " schedule expression: '" + schedule + "'";
      LOG.error(message, iae);
      throw new InvalidInputException(message);
    }
  }

  @Override
  public void scheduledQueryMaintenance(ScheduledQueryMaintenanceRequest request)
      throws MetaException, NoSuchObjectException, AlreadyExistsException, InvalidInputException {
    ensureScheduledQueriesEnabled();
    switch (request.getType()) {
    case CREATE:
      scheduledQueryInsert(request.getScheduledQuery());
      break;
    case ALTER:
      scheduledQueryUpdate(request.getScheduledQuery());
      break;
    case DROP:
      scheduledQueryDelete(request.getScheduledQuery());
      break;
    default:
      throw new MetaException("invalid request");
    }
  }

  public void scheduledQueryInsert(ScheduledQuery scheduledQuery)
      throws NoSuchObjectException, AlreadyExistsException, InvalidInputException {
    MScheduledQuery schq = MScheduledQuery.fromThrift(scheduledQuery);
    boolean commited = false;
    try {
      Optional<MScheduledQuery> existing = getMScheduledQuery(scheduledQuery.getScheduleKey());
      if (existing.isPresent()) {
        throw new AlreadyExistsException(
            "Scheduled query with name: " + scheduledQueryKeyRef(scheduledQuery.getScheduleKey()) + " already exists.");
      }
      openTransaction();
      Integer nextExecutionTime = computeNextExecutionTime(schq.getSchedule());
      schq.setNextExecution(nextExecutionTime);
      pm.makePersistent(schq);
      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, null);
    }
  }

  public void scheduledQueryDelete(ScheduledQuery scheduledQuery) throws NoSuchObjectException, AlreadyExistsException {
    MScheduledQuery schq = MScheduledQuery.fromThrift(scheduledQuery);
    boolean commited = false;
    try {
      openTransaction();
      Optional<MScheduledQuery> existing = getMScheduledQuery(scheduledQuery.getScheduleKey());
      if (!existing.isPresent()) {
        throw new NoSuchObjectException(
            "Scheduled query with name: " + scheduledQueryKeyRef(schq.getScheduleKey()) + " doesn't exists.");
      }
      MScheduledQuery persisted = existing.get();
      pm.deletePersistent(persisted);
      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, null);
    }
  }

  public void scheduledQueryUpdate(ScheduledQuery scheduledQuery)
      throws NoSuchObjectException, AlreadyExistsException, InvalidInputException {
    MScheduledQuery schq = MScheduledQuery.fromThrift(scheduledQuery);
    boolean commited = false;
    try {
      Optional<MScheduledQuery> existing = getMScheduledQuery(scheduledQuery.getScheduleKey());
      if (!existing.isPresent()) {
        throw new NoSuchObjectException(
            "Scheduled query with name: " + scheduledQueryKeyRef(scheduledQuery.getScheduleKey()) + " doesn't exists.");
      }
      openTransaction();
      MScheduledQuery persisted = existing.get();
      persisted.doUpdate(schq);
      if (!scheduledQuery.isSetNextExecution()) {
        Integer nextExecutionTime = computeNextExecutionTime(schq.getSchedule());
        persisted.setNextExecution(nextExecutionTime);
      } else {
        persisted.setNextExecution(schq.getNextExecution());
      }
      pm.makePersistent(persisted);
      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, null);
    }
  }

  @Override
  public ScheduledQuery getScheduledQuery(ScheduledQueryKey key) throws NoSuchObjectException {
    Optional<MScheduledQuery> mScheduledQuery = getMScheduledQuery(key);
    if (!mScheduledQuery.isPresent()) {
      throw new NoSuchObjectException(
          "There is no scheduled query for: " + scheduledQueryKeyRef(key));
    }
    return mScheduledQuery.get().toThrift();

  }

  private String scheduledQueryKeyRef(ScheduledQueryKey key) {
    return key.getScheduleName() + "@" + key.getClusterNamespace();
  }

  public Optional<MScheduledQuery> getMScheduledQuery(ScheduledQueryKey key) {
    MScheduledQuery s = null;
    boolean commited = false;
    Query query = null;
    try {
      openTransaction();
      query = pm.newQuery(MScheduledQuery.class, "scheduleName == sName && clusterNamespace == ns");
      query.declareParameters("java.lang.String sName, java.lang.String ns");
      query.setUnique(true);
      s = (MScheduledQuery) query.execute(key.getScheduleName(), key.getClusterNamespace());
      pm.retrieve(s);
      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, query);
    }
    return Optional.ofNullable(s);
  }

  @Override
  public int deleteScheduledExecutions(int maxRetainSecs) {
    if (maxRetainSecs < 0) {
      LOG.debug("scheduled executions retention is disabled");
      return 0;
    }
    boolean committed = false;
    Query q = null;
    try {
      openTransaction();
      int maxCreateTime = (int) (System.currentTimeMillis() / 1000) - maxRetainSecs;
      q = pm.newQuery(MScheduledExecution.class);
      q.setFilter("startTime <= maxCreateTime");
      q.declareParameters("int maxCreateTime");
      long deleted = q.deletePersistentAll(maxCreateTime);
      committed = commitTransaction();
      return (int) deleted;
    } finally {
      rollbackAndCleanup(committed, q);
    }
  }

  @Override
  public int markScheduledExecutionsTimedOut(int timeoutSecs) throws InvalidOperationException, MetaException {
    if (timeoutSecs < 0) {
      LOG.debug("scheduled executions - time_out mark is disabled");
      return 0;
    }
    boolean committed = false;
    Query q = null;
    try {
      openTransaction();
      int maxLastUpdateTime = (int) (System.currentTimeMillis() / 1000) - timeoutSecs;
      q = pm.newQuery(MScheduledExecution.class);
      q.setFilter("lastUpdateTime <= maxLastUpdateTime && (state == 'INITED' || state == 'EXECUTING')");
      q.declareParameters("int maxLastUpdateTime");

      List<MScheduledExecution> results = (List<MScheduledExecution>) q.execute(maxLastUpdateTime);
      for (MScheduledExecution e : results) {

        ScheduledQueryProgressInfo info = new ScheduledQueryProgressInfo();
        info.setScheduledExecutionId(e.getScheduledExecutionId());
        info.setState(QueryState.TIMED_OUT);
        info.setErrorMessage(
            "Query stuck in: " + e.getState() + " state for >" + timeoutSecs + " seconds. Execution timed out.");
        //        info.set
        scheduledQueryProgress(info);
      }

      recoverInvalidScheduledQueryState(timeoutSecs);
      committed = commitTransaction();
      return results.size();
    } finally {
      rollbackAndCleanup(committed, q);
    }
  }

  private void recoverInvalidScheduledQueryState(int timeoutSecs) {
    int maxLastUpdateTime = (int) (System.currentTimeMillis() / 1000) - timeoutSecs;
    try (QueryWrapper q = new QueryWrapper(pm.newQuery(MScheduledQuery.class))) {
      q.setFilter("activeExecution != null");

      List<MScheduledQuery> results = (List<MScheduledQuery>) q.execute();
      for (MScheduledQuery e : results) {
        Integer lastUpdateTime = e.getActiveExecution().getLastUpdateTime();
        if (lastUpdateTime == null || lastUpdateTime < maxLastUpdateTime) {
          LOG.error("Scheduled query: {} stuck with an activeExecution - clearing",
              scheduledQueryKeyRef(e.getScheduleKey()));
          e.setActiveExecution(null);
          pm.makePersistent(e);
        }
      }
    }
  }

  /* anonymization extensions */

  @Override
  public void createErasurePolicy(final ErasurePolicy erasurePolicy) {
    boolean committed = false;
    try {
      openTransaction();
      final MErasurePolicy mAnonPolicy = convertToMErasurePolicy(erasurePolicy);
      pm.makePersistent(mAnonPolicy);
      committed = commitTransaction();
    } finally {
      if (!committed) {
        rollbackTransaction();
      }
    }
  }

  private MErasurePolicy convertToMErasurePolicy(final ErasurePolicy anonPolicy) {
    if (anonPolicy == null) {
      return null;
    }
    return new MErasurePolicy(anonPolicy.getPolicyName());
  }

  @Override
  public void dropErasurePolicy(final String policyName, final boolean ifExists) throws NoSuchObjectException {
    boolean success = false;
    Query memberQuery = null;
    Query versionQuery = null;
    try {
      openTransaction();
      MErasurePolicy mAnonPolicy = getMErasurePolicy(policyName);
      pm.retrieve(mAnonPolicy);
      if (mAnonPolicy == null) {
        throw new NoSuchObjectException("policy " + policyName + " not found");
      }
      // Concurrency: refuse the drop if any binding still references the
      // policy, or if any policy version exists. The audit trail in
      // MErasurePolicyVersion / MErasurePolicyLifecycleEvent is meaningful
      // only as long as the policy header is around to anchor it.
      memberQuery = pm.newQuery(MErasurePolicyBindingMember.class, "policy == p1");
      memberQuery.declareParameters(MErasurePolicy.class.getName() + " p1");
      memberQuery.setResult("count(this)");
      final long memberCount = (Long) memberQuery.execute(mAnonPolicy);
      if (memberCount > 0) {
        throw new NoSuchObjectException(
            "policy '" + policyName + "' is still attached to " + memberCount
                + " binding(s); DETACH first.");
      }
      // A DRAFT-only policy carries no audit-relevant state, so its versions and
      // their statements/rules/lifecycle events are removed along with the policy.
      // If ANY version has advanced past DRAFT, refuse — the rows-never-deleted
      // invariant protects the audit trail. (The analyzer enforces the same rule;
      // this is the metastore-side guard, and it replaces the old blanket refusal
      // that made DRAFT-only policies undroppable.)
      versionQuery = pm.newQuery(MErasurePolicyVersion.class, "policy == p1");
      versionQuery.declareParameters(MErasurePolicy.class.getName() + " p1");
      List<MErasurePolicyVersion> versions =
          (List<MErasurePolicyVersion>) versionQuery.execute(mAnonPolicy);
      for (MErasurePolicyVersion v : versions) {
        if (!"DRAFT".equals(v.getStatus())) {
          throw new NoSuchObjectException(
              "policy '" + policyName + "' has a non-DRAFT version (" + v.getVersionLabel()
                  + " is " + v.getStatus() + "); refusing drop to preserve the audit trail. "
                  + "Use DEACTIVATE ERASURE POLICY " + policyName + " for operational retirement.");
        }
      }
      // All DRAFT: tear down each version's lifecycle events, then the versions.
      // (The policy body is persisted flat in ERASURE_POLICY_VERSIONS.SOURCE_TEXT,
      // so there are no per-version statement/rule rows to remove.)
      for (MErasurePolicyVersion v : versions) {
        Query lifecycleQuery = pm.newQuery(MErasurePolicyLifecycleEvent.class, "version == v1");
        lifecycleQuery.declareParameters(MErasurePolicyVersion.class.getName() + " v1");
        lifecycleQuery.deletePersistentAll(v);
        lifecycleQuery.closeAll();
      }
      if (!versions.isEmpty()) {
        pm.deletePersistentAll(versions);
      }
      // Grants (POLICY_PRIVS keys on policy_id, not a JDO relationship): a dropped
      // policy's privileges are meaningless, so remove them with the policy.
      Query privQuery = pm.newQuery(MPolicyPriv.class, "policyId == pid");
      privQuery.declareParameters("long pid");
      privQuery.deletePersistentAll(jdoId(mAnonPolicy));
      privQuery.closeAll();

      pm.deletePersistentAll(mAnonPolicy);

      success = commitTransaction();
    } finally {
      if (memberQuery != null) memberQuery.closeAll();
      if (versionQuery != null) versionQuery.closeAll();
      if (!success) {
        rollbackTransaction();
      }
    }
  }

  private MErasurePolicy getMErasurePolicy(final String policyName) {
    MErasurePolicy mAnonPolicy = null;
    boolean commited = false;
    Query query = null;
    try {
      openTransaction();
      final String normalizedPolicyName = normalizeIdentifier(policyName);
      query = pm.newQuery(MErasurePolicy.class, "policyName == policyName1");
      query.declareParameters("java.lang.String policyName1");
      query.setUnique(true);
      mAnonPolicy = (MErasurePolicy) query.execute(normalizedPolicyName);
      pm.retrieve(mAnonPolicy);
      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, query);
    }
    return mAnonPolicy;
  }

  //region legacy indexing

  @Override
  public boolean addIndex(Index index) throws InvalidObjectException, MetaException {
    boolean commited = false;
    try {
      openTransaction();
      MIndex mIndex = convertToMIndex(index);
      pm.makePersistent(mIndex);
      commited = commitTransaction();
      return true;
    } finally {
      if (!commited) {
        rollbackTransaction();
        return false;
      }
    }
  }

  /** DAE: null-returning table lookup over the RawStore/TableStore API (ObjectStore.getMTable moved upstream). */
  private MTable findMTableOrNull(String catName, String dbName, String tblName) {
    try {
      return ensureGetMTable(catName, dbName, tblName);
    } catch (NoSuchObjectException e) {
      return null;
    }
  }

  private MIndex convertToMIndex(Index index) throws InvalidObjectException, MetaException {
    StorageDescriptor sd = index.getSd();
    if (sd == null) {
      throw new InvalidObjectException("Storage descriptor is not defined for index.");
    }

    MStorageDescriptor mStorageDescriptor = convertToMStorageDescriptor(sd);
    String[] parsedDbName = parseDbName(index.getDbName(), conf);
    String catName = parsedDbName[CAT_NAME];
    String dbName = parsedDbName[DB_NAME];

    MTable mOrigTable = findMTableOrNull(catName, dbName, index.getOrigTableName());
    if (mOrigTable == null) {
      throw new InvalidObjectException("Original table does not exist for the given index.");
    }

//    String[] qualified = TableName.getDbTable(index.getDbName(), index.getIndexTableName());
    MTable mIndexTable = findMTableOrNull(catName, dbName, index.getIndexTableName());
    if (mIndexTable == null) {
      throw new InvalidObjectException("Underlying index table does not exist for the given index.");
    }

    return new MIndex(normalizeIdentifier(index.getIndexName()), mOrigTable, index.getCreateTime(),
      index.getLastAccessTime(), mIndexTable, mStorageDescriptor,
      index.getIndexHandlerClass(), index.isDeferredRebuild(),
      index.getPageSize(), index.getBufferPoolSize(),
      index.getPointerType(), index.getIndexType().toString());
  }

  @Override
  public Index getIndex(String dbName, String origTableName, String indexName) throws MetaException {
    openTransaction();
    MIndex mIndex = this.getMIndex(dbName, origTableName, indexName);
    Index index = convertToIndex(mIndex);
    commitTransaction();
    return index;
  }

  private MIndex getMIndex(final String dbName, final String originalTableName, final String indexName) throws MetaException {
    MIndex mIndex = null;
    boolean commited = false;
    Query query = null;
    try {
      openTransaction();
      final String normalizedDbName = normalizeIdentifier(dbName);
      final String normalizedOriginalTableName = normalizeIdentifier(originalTableName);
      final String catName = getDefaultCatalog(conf);
      final String normalizedIndexName = normalizeIdentifier(indexName);
      MTable mTable = findMTableOrNull(catName, normalizedDbName, normalizedOriginalTableName);
      if (mTable == null) {
        commited = commitTransaction();
        return null;
      }
      query = pm.newQuery(MIndex.class, "origTable.tableName == t1 && origTable.database.name == t2 && indexName == t3");
      query.declareParameters("java.lang.String t1, java.lang.String t2, java.lang.String t3");
      query.setUnique(true);
      mIndex = (MIndex) query.execute(normalizedOriginalTableName, normalizedDbName, normalizedIndexName);
      pm.retrieve(mIndex);
      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, query);
    }
    return mIndex;
  }

  private Index convertToIndex(final MIndex mIndex) throws MetaException {
    if (mIndex == null) {
      return null;
    }

    MTable mOrigTable = mIndex.getOrigTable();
    MTable mIndexTable = mIndex.getIndexTable();

    return new Index(
      mIndex.getIndexName(),
      mIndex.getIndexHandlerClass(),
      mOrigTable.getDatabase().getName(),
      mOrigTable.getTableName(),
      mIndex.getCreateTime(),
      mIndex.getLastAccessTime(),
      mIndexTable.getTableName(),
      convertToStorageDescriptor(mIndex.getSd(), false, false, conf),
      mIndex.getDeferredRebuild(),
      mIndex.getPageSize(), mIndex.getBufferPoolSize(),
      mIndex.getPointerType(), IndexType.valueOf(mIndex.getIndexType()));
  }

  @Override
  public boolean dropIndex(String dbName, String origTableName, String indexName) throws MetaException {
    boolean success = false;
    try {
      openTransaction();
      MIndex index = getMIndex(dbName, origTableName, indexName);
      if (index != null) {
        pm.deletePersistent(index);
      }
      success = commitTransaction();
    } finally {
      if (!success) {
        rollbackTransaction();
      }
    }
    return success;
  }

  @Override
  public List<Index> getIndexes(String dbName, String origTableName, int max) throws MetaException {
    boolean success = false;
    Query query = null;
    try {
      LOG.debug("Executing getIndexes");
      openTransaction();

      dbName = normalizeIdentifier(dbName);
      origTableName = normalizeIdentifier(origTableName);
      query = pm.newQuery(MIndex.class, "origTable.tableName == t1 && origTable.database.name == t2");
      query.declareParameters("java.lang.String t1, java.lang.String t2");
      List<MIndex> mIndexes = (List<MIndex>) query.execute(origTableName, dbName);
      pm.retrieveAll(mIndexes);

      List<Index> indexes = new ArrayList<Index>(mIndexes.size());
      for (MIndex mIdx : mIndexes) {
        indexes.add(this.convertToIndex(mIdx));
      }
      success = commitTransaction();
      LOG.debug("Done retrieving all objects for getIndexes");

      return indexes;
    } finally {
      rollbackAndCleanup(success, query);
    }
  }
  //endregion

  @Override
  public void dropAnonIndex(final String indexName) {
    boolean success = false;
    try {
      openTransaction();
      MErasureIndex mAnonIndex = getMErasureIndex(indexName);
      pm.retrieve(mAnonIndex);
      if (mAnonIndex != null) {
        pm.deletePersistentAll(mAnonIndex);
      }
      success = commitTransaction();
    } finally {
      if (!success) {
        rollbackTransaction();
      }
    }
  }

  private MErasureIndex getMErasureIndex(final String indexName) {
    MErasureIndex mAnonIndex = null;
    boolean commited = false;
    Query query = null;
    try {
      openTransaction();
      final String normalizedIndexName = normalizeIdentifier(indexName);
      query = pm.newQuery(MErasureIndex.class, "indexName == ix_name");
      query.declareParameters("java.lang.String ix_name");
      query.setUnique(true);
      mAnonIndex = (MErasureIndex) query.execute(normalizedIndexName);
      pm.retrieve(mAnonIndex);
      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, query);
    }
    return mAnonIndex;
  }

  @Override
  public ErasurePolicy getErasurePolicy(String policyName) throws MetaException, NoSuchObjectException, InvalidObjectException, InvalidInputException {
    final MErasurePolicy mAnonPolicy = getMErasurePolicy(policyName);
    if(mAnonPolicy == null){
      return null;
    }
    final ErasurePolicy ep = new ErasurePolicy(mAnonPolicy.getPolicyName());
    ep.setPolicyId(jdoId(mAnonPolicy));
    return ep;
  }

  @Override
  public List<PolicyInfo> getAllErasurePolicies() throws MetaException {
    boolean commited = false;
    List<PolicyInfo> policies = new ArrayList<>();
    Query query = null;
    try {
      openTransaction();
      query = pm.newQuery(MErasurePolicy.class);
      query.setOrdering("policyName ascending");
      List<MErasurePolicy> mAnonPolicies = (List<MErasurePolicy>) query.executeWithArray();
      for(MErasurePolicy mAnonPolicy : mAnonPolicies){
        PolicyInfo policyInfo = new PolicyInfo(mAnonPolicy.getPolicyName(), null);
        policyInfo.setPolicyId(jdoId(mAnonPolicy));
        policies.add(policyInfo);
      }
      commited = commitTransaction();
    } finally {
      rollbackAndCleanup(commited, query);
    }
    return policies;
  }

  //region erasure policy governance

  private static long jdoId(Object o) {
    Object id = javax.jdo.JDOHelper.getObjectId(o);
    if (id == null) {
      return 0L;
    }
    final String s = id.toString();
    // DataNucleus datastore-identity toString is "<id>[OID]<class>"; older JDO
    // implementations emit "<class>:<id>". Strip everything that is not the
    // leading or trailing numeric component.
    final int oidx = s.indexOf("[OID]");
    if (oidx > 0) {
      return Long.parseLong(s.substring(0, oidx));
    }
    final int cidx = s.indexOf(':');
    if (cidx >= 0) {
      return Long.parseLong(s.substring(cidx + 1));
    }
    return Long.parseLong(s);
  }

  private MErasurePolicyVersion convertToMErasurePolicyVersion(
      org.apache.hadoop.hive.metastore.api.ErasurePolicyVersion v) {
    if (v == null) {
      return null;
    }
    MErasurePolicy policy = getMErasurePolicy(v.getPolicyName());
    if (policy == null) {
      return null;
    }
    MErasurePolicyVersion m = new MErasurePolicyVersion(policy, v.getVersionLabel(),
        v.getStatus() == null ? null : v.getStatus().name(),
        v.getIdentityFieldName(),
        v.getIdentityFieldType() == null ? null : v.getIdentityFieldType().name(),
        v.getSchemaType() == null ? null : v.getSchemaType().name(),
        v.getSourcePath(), v.getSourceChecksum());
    m.setSourceText(v.getSourceText());
    m.setValidatedBy(v.getValidatedBy());
    if (v.isSetValidatedTs()) {
      m.setValidatedTs(v.getValidatedTs());
    }
    m.setActivatedBy(v.getActivatedBy());
    if (v.isSetActivatedTs()) {
      m.setActivatedTs(v.getActivatedTs());
    }
    m.setDeactivatedBy(v.getDeactivatedBy());
    if (v.isSetDeactivatedTs()) {
      m.setDeactivatedTs(v.getDeactivatedTs());
    }
    return m;
  }

  private org.apache.hadoop.hive.metastore.api.ErasurePolicyVersion convertToErasurePolicyVersion(
      MErasurePolicyVersion m) {
    if (m == null) {
      return null;
    }
    org.apache.hadoop.hive.metastore.api.ErasurePolicyVersion v =
        new org.apache.hadoop.hive.metastore.api.ErasurePolicyVersion();
    v.setVersionId(jdoId(m));
    v.setPolicyName(m.getPolicy() == null ? null : m.getPolicy().getPolicyName());
    v.setVersionLabel(m.getVersionLabel());
    if (m.getStatus() != null) {
      v.setStatus(org.apache.hadoop.hive.metastore.api.PolicyVersionStatus.valueOf(m.getStatus()));
    }
    v.setIdentityFieldName(m.getIdentityFieldName());
    if (m.getIdentityFieldType() != null) {
      v.setIdentityFieldType(org.apache.hadoop.hive.metastore.api.PolicyLiteralKind.valueOf(m.getIdentityFieldType()));
    }
    if (m.getSchemaType() != null) {
      v.setSchemaType(org.apache.hadoop.hive.metastore.api.PolicyLiteralKind.valueOf(m.getSchemaType()));
    }
    v.setSourcePath(m.getSourcePath());
    v.setSourceChecksum(m.getSourceChecksum());
    v.setSourceText(m.getSourceText());
    v.setValidatedBy(m.getValidatedBy());
    if (m.getValidatedTs() != null) {
      v.setValidatedTs(m.getValidatedTs());
    }
    v.setActivatedBy(m.getActivatedBy());
    if (m.getActivatedTs() != null) {
      v.setActivatedTs(m.getActivatedTs());
    }
    v.setDeactivatedBy(m.getDeactivatedBy());
    if (m.getDeactivatedTs() != null) {
      v.setDeactivatedTs(m.getDeactivatedTs());
    }
    return v;
  }

  @Override
  public org.apache.hadoop.hive.metastore.api.ErasurePolicyVersion addErasurePolicyVersion(
      org.apache.hadoop.hive.metastore.api.ErasurePolicyVersion version)
      throws InvalidObjectException, MetaException {
    boolean committed = false;
    try {
      openTransaction();
      MErasurePolicyVersion m = convertToMErasurePolicyVersion(version);
      if (m == null) {
        throw new InvalidObjectException("policy " + version.getPolicyName() + " not found");
      }
      pm.makePersistent(m);
      pm.flush();
      org.apache.hadoop.hive.metastore.api.ErasurePolicyVersion out = convertToErasurePolicyVersion(m);
      committed = commitTransaction();
      return out;
    } finally {
      if (!committed) {
        rollbackTransaction();
      }
    }
  }

  private MErasurePolicyVersion getMErasurePolicyVersion(String policyName, String versionLabel) {
    Query query = null;
    try {
      query = pm.newQuery(MErasurePolicyVersion.class,
          "policy.policyName == p1 && versionLabel == p2");
      query.declareParameters("java.lang.String p1, java.lang.String p2");
      query.setUnique(true);
      MErasurePolicyVersion m =
          (MErasurePolicyVersion) query.execute(normalizeIdentifier(policyName), versionLabel);
      pm.retrieve(m);
      return m;
    } finally {
      if (query != null) {
        query.closeAll();
      }
    }
  }

  @Override
  public org.apache.hadoop.hive.metastore.api.ErasurePolicyVersion getErasurePolicyVersion(
      String policyName, String versionLabel) throws NoSuchObjectException, MetaException {
    boolean committed = false;
    try {
      openTransaction();
      MErasurePolicyVersion m = getMErasurePolicyVersion(policyName, versionLabel);
      if (m == null) {
        throw new NoSuchObjectException(
            "erasure policy version " + policyName + "/" + versionLabel + " not found");
      }
      org.apache.hadoop.hive.metastore.api.ErasurePolicyVersion out = convertToErasurePolicyVersion(m);
      committed = commitTransaction();
      return out;
    } finally {
      if (!committed) {
        rollbackTransaction();
      }
    }
  }

  @Override
  public List<org.apache.hadoop.hive.metastore.api.ErasurePolicyVersion> listErasurePolicyVersions(
      String policyName) throws NoSuchObjectException, MetaException {
    boolean committed = false;
    Query query = null;
    List<org.apache.hadoop.hive.metastore.api.ErasurePolicyVersion> out = new ArrayList<>();
    try {
      openTransaction();
      MErasurePolicy policy = getMErasurePolicy(policyName);
      if (policy == null) {
        throw new NoSuchObjectException("policy " + policyName + " not found");
      }
      query = pm.newQuery(MErasurePolicyVersion.class, "policy.policyName == p1");
      query.declareParameters("java.lang.String p1");
      query.setOrdering("versionLabel ascending");
      List<MErasurePolicyVersion> ms =
          (List<MErasurePolicyVersion>) query.execute(normalizeIdentifier(policyName));
      for (MErasurePolicyVersion m : ms) {
        out.add(convertToErasurePolicyVersion(m));
      }
      committed = commitTransaction();
      return out;
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  @Override
  public void updateErasurePolicyVersionStatus(long versionId,
      org.apache.hadoop.hive.metastore.api.PolicyVersionStatus newStatus, String principal)
      throws NoSuchObjectException, InvalidObjectException, MetaException {
    boolean committed = false;
    try {
      openTransaction();
      MErasurePolicyVersion m;
      try {
        m = pm.getObjectById(MErasurePolicyVersion.class, versionId);
      } catch (JDOObjectNotFoundException e) {
        throw new NoSuchObjectException("erasure policy version id=" + versionId + " not found");
      }
      m.setStatus(newStatus == null ? null : newStatus.name());
      long now = System.currentTimeMillis();
      if (newStatus != null) {
        switch (newStatus) {
        case VALIDATED:
          // Single VALIDATED: refuse (and roll back) when any OTHER version of
          // the same policy is already VALIDATED, using a serialized read in
          // THIS transaction so two concurrent VALIDATEs of different drafts
          // cannot both commit. The analyzer's unserialised pre-scan stays the
          // friendly fast path; this is the race-proof backstop.
          refuseIfOtherValidatedVersion(m, versionId);
          m.setValidatedBy(principal);
          m.setValidatedTs(now);
          break;
        case ACTIVE:
          // Close the bind-time-only conflict gap: a binding references a policy
          // by name, so ACTIVATE swaps the active version in transparently -- but
          // the new version's rules may conflict with another policy already bound
          // to the same table, a conflict the bind-time check (Section 4.6) never
          // re-ran. Re-run it here, inside the activation transaction, over every
          // binding that names this policy, so a conflicting activation is refused
          // atomically rather than silently introduced.
          refuseIfActivationConflictsWithBoundPolicies(m);
          m.setActivatedBy(principal);
          m.setActivatedTs(now);
          // Single ACTIVE: atomically demote every OTHER ACTIVE
          // version of the same policy to SUPERSEDED in THIS transaction, so
          // ACTIVATE leaves exactly one ACTIVE row even across a crash (the
          // prior per-version demote-then-promote across N transactions left 0
          // ACTIVE on a crash), and a serialized read serialises concurrent
          // ACTIVATE of the same policy so it cannot race to 2 ACTIVE.
          supersedeOtherActiveVersions(m, versionId, principal, now);
          break;
        case INACTIVE:
        case SUPERSEDED:
          m.setDeactivatedBy(principal);
          m.setDeactivatedTs(now);
          break;
        default:
          break;
        }
      }
      committed = commitTransaction();
    } finally {
      if (!committed) {
        rollbackTransaction();
      }
    }
  }

  /**
   * Within the current transaction, demote every ACTIVE version of {@code
   * candidate}'s policy other than {@code candidate} to SUPERSEDED. Issued with
   * a serialized read (SELECT ... FOR UPDATE) so concurrent ACTIVATE commands
   * for the same policy serialise rather than both committing an ACTIVE row.
   * Called only while promoting {@code candidate} to ACTIVE, so the net
   * post-commit state is exactly one ACTIVE version.
   */
  private void supersedeOtherActiveVersions(final MErasurePolicyVersion candidate,
      final long candidateVersionId, final String principal, final long now) {
    if (candidate.getPolicy() == null) {
      return;
    }
    final String policyName = candidate.getPolicy().getPolicyName();
    Query query = null;
    try {
      query = pm.newQuery(MErasurePolicyVersion.class,
          "policy.policyName == p1 && status == p2");
      query.declareParameters("java.lang.String p1, java.lang.String p2");
      query.setSerializeRead(true);
      @SuppressWarnings("unchecked")
      final java.util.List<MErasurePolicyVersion> actives =
          (java.util.List<MErasurePolicyVersion>) query.execute(policyName, "ACTIVE");
      for (final MErasurePolicyVersion v : actives) {
        if (jdoId(v) == candidateVersionId) {
          continue;
        }
        v.setStatus(org.apache.hadoop.hive.metastore.api.PolicyVersionStatus.SUPERSEDED.name());
        v.setDeactivatedBy(principal);
        v.setDeactivatedTs(now);
      }
    } finally {
      if (query != null) {
        query.closeAll();
      }
    }
  }

  /**
   * Within the current transaction, refuse to mark {@code candidate} VALIDATED
   * when any OTHER version of its policy is already VALIDATED. Issued with a
   * serialized read (SELECT ... FOR UPDATE) so concurrent VALIDATE commands
   * for the same policy serialise rather than both committing a VALIDATED row.
   * Unlike ACTIVATE (which supersedes), the contract here is to REFUSE: the
   * thrown exception rolls the transaction back and the operator must
   * INVALIDATE or ACTIVATE the pending version first.
   */
  private void refuseIfOtherValidatedVersion(final MErasurePolicyVersion candidate,
      final long candidateVersionId) throws InvalidObjectException {
    if (candidate.getPolicy() == null) {
      return;
    }
    final String policyName = candidate.getPolicy().getPolicyName();
    Query query = null;
    try {
      query = pm.newQuery(MErasurePolicyVersion.class,
          "policy.policyName == p1 && status == p2");
      query.declareParameters("java.lang.String p1, java.lang.String p2");
      query.setSerializeRead(true);
      @SuppressWarnings("unchecked")
      final java.util.List<MErasurePolicyVersion> validated =
          (java.util.List<MErasurePolicyVersion>) query.execute(policyName, "VALIDATED");
      for (final MErasurePolicyVersion v : validated) {
        if (jdoId(v) == candidateVersionId) {
          continue;
        }
        throw new InvalidObjectException("policy '" + policyName
            + "' already has a VALIDATED version (id=" + jdoId(v) + ", label="
            + v.getVersionLabel() + "); INVALIDATE or ACTIVATE it first");
      }
    } finally {
      if (query != null) {
        query.closeAll();
      }
    }
  }

  /**
   * Within the current activation transaction, refuse to promote {@code candidate}
   * to ACTIVE when its rules would conflict, under EXPLICIT resolution, with
   * another policy already bound to the same table. Bindings reference policies by
   * name, so ACTIVATE swaps the active version in without an ALTER TABLE; the cost
   * is that the bind-time cross-policy conflict check (Section 4.6) was never
   * re-run, letting a new version silently introduce a conflict on an already-bound
   * table. This re-runs it over every binding that names this policy. STRICTEST
   * bindings tolerate overlap (the resolver deterministically picks the strictest
   * action) and are skipped, matching ATTACH; a member with no parseable ACTIVE
   * source makes a binding unanalysable and is skipped rather than spuriously
   * rejected.
   */
  private void refuseIfActivationConflictsWithBoundPolicies(final MErasurePolicyVersion candidate)
      throws InvalidObjectException {
    final MErasurePolicy policy = candidate.getPolicy();
    if (policy == null) {
      return;
    }
    final String activatedName = policy.getPolicyName();
    final String candidateSrc = candidate.getSourceText();
    if (candidateSrc == null || candidateSrc.isEmpty()) {
      return;
    }

    // Every distinct binding that names this policy (one member row per pair).
    final java.util.List<MErasurePolicyBinding> bindings = new java.util.ArrayList<>();
    final java.util.Set<Long> seen = new java.util.HashSet<>();
    Query memberQuery = null;
    try {
      memberQuery = pm.newQuery(MErasurePolicyBindingMember.class, "policy == p1");
      memberQuery.declareParameters(MErasurePolicy.class.getName() + " p1");
      @SuppressWarnings("unchecked")
      final java.util.List<MErasurePolicyBindingMember> members =
          (java.util.List<MErasurePolicyBindingMember>) memberQuery.execute(policy);
      for (final MErasurePolicyBindingMember mm : members) {
        final MErasurePolicyBinding b = mm.getBinding();
        if (b != null && seen.add(jdoId(b))) {
          bindings.add(b);
        }
      }
    } finally {
      if (memberQuery != null) {
        memberQuery.closeAll();
      }
    }

    for (final MErasurePolicyBinding binding : bindings) {
      // Only EXPLICIT bindings can be broken by a new conflicting version.
      if ("STRICTEST".equalsIgnoreCase(binding.getResolutionMode())) {
        continue;
      }
      // Build name -> parsed policy over the binding's members, using the
      // CANDIDATE source for the policy being activated and each other member's
      // ACTIVE source -- i.e. the rule set that WOULD be in force post-activation.
      final java.util.Map<String, org.apache.hive.hep.ParsedPolicy> attached =
          new java.util.LinkedHashMap<>();
      boolean analysable = true;
      Query memQ = null;
      try {
        memQ = pm.newQuery(MErasurePolicyBindingMember.class, "binding == b1");
        memQ.declareParameters(MErasurePolicyBinding.class.getName() + " b1");
        @SuppressWarnings("unchecked")
        final java.util.List<MErasurePolicyBindingMember> bms =
            (java.util.List<MErasurePolicyBindingMember>) memQ.execute(binding);
        for (final MErasurePolicyBindingMember bm : bms) {
          final MErasurePolicy mp = bm.getPolicy();
          if (mp == null) {
            continue;
          }
          final String name = mp.getPolicyName();
          final String src = name.equals(activatedName)
              ? candidateSrc : activeSourceTextInTxn(name);
          if (src == null || src.isEmpty()) {
            analysable = false;   // a member with no ACTIVE version cannot be reasoned about
            break;
          }
          try {
            attached.put(name, org.apache.hive.hep.ErasurePolicyValidator.parse(src));
          } catch (RuntimeException pe) {
            analysable = false;
            break;
          }
        }
      } finally {
        if (memQ != null) {
          memQ.closeAll();
        }
      }
      if (!analysable || attached.size() < 2) {
        continue;   // a single-policy binding can never carry a cross-policy conflict
      }
      final org.apache.hive.hep.PolicyConflictDetector.Report report =
          org.apache.hive.hep.PolicyConflictDetector.analyse(
              attached, org.apache.hive.hep.PolicyConflictDetector.ResolutionMode.EXPLICIT);
      if (report.hasConflicts()) {
        final StringBuilder msg = new StringBuilder("ACTIVATE ERASURE POLICY '")
            .append(activatedName)
            .append("' refused: the activated version conflicts (EXPLICIT resolution) with "
                + "another policy bound to table id ").append(binding.getTblId())
            .append(" column '").append(binding.getColumnName()).append("'. ")
            .append(report.conflicts.size()).append(" conflict(s): ");
        for (final org.apache.hive.hep.PolicyConflictDetector.Conflict c : report.conflicts) {
          msg.append(c).append("; ");
        }
        msg.append("DETACH the binding, switch it to STRICTEST, or revise the version before activating.");
        throw new InvalidObjectException(msg.toString());
      }
    }
  }

  /** ACTIVE-version source text for {@code policyName}, read in the CURRENT txn. */
  private String activeSourceTextInTxn(final String policyName) {
    Query q = null;
    try {
      q = pm.newQuery(MErasurePolicyVersion.class, "policy.policyName == p1 && status == p2");
      q.declareParameters("java.lang.String p1, java.lang.String p2");
      q.setUnique(true);
      final MErasurePolicyVersion v =
          (MErasurePolicyVersion) q.execute(normalizeIdentifier(policyName), "ACTIVE");
      return v == null ? null : v.getSourceText();
    } finally {
      if (q != null) {
        q.closeAll();
      }
    }
  }

  @Override
  public org.apache.hadoop.hive.metastore.api.ErasurePolicyVersion getActiveErasurePolicyVersion(
      String policyName) throws NoSuchObjectException, MetaException {
    boolean committed = false;
    Query query = null;
    try {
      openTransaction();
      query = pm.newQuery(MErasurePolicyVersion.class,
          "policy.policyName == p1 && status == p2");
      query.declareParameters("java.lang.String p1, java.lang.String p2");
      query.setUnique(true);
      MErasurePolicyVersion m =
          (MErasurePolicyVersion) query.execute(normalizeIdentifier(policyName), "ACTIVE");
      if (m == null) {
        throw new NoSuchObjectException("no ACTIVE version for policy " + policyName);
      }
      org.apache.hadoop.hive.metastore.api.ErasurePolicyVersion out = convertToErasurePolicyVersion(m);
      committed = commitTransaction();
      return out;
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  @Override
  public List<org.apache.hadoop.hive.metastore.api.ErasurePolicyStatement> getErasurePolicyStatements(
      long versionId) throws NoSuchObjectException, MetaException {
    // The policy body is persisted flat in ERASURE_POLICY_VERSIONS.SOURCE_TEXT;
    // there is no per-version statement table, so this reader is always empty.
    return java.util.Collections.emptyList();
  }

  @Override
  public List<org.apache.hadoop.hive.metastore.api.ErasurePolicyRule> getErasurePolicyRules(
      long statementId) throws NoSuchObjectException, MetaException {
    // The policy body is persisted flat in ERASURE_POLICY_VERSIONS.SOURCE_TEXT;
    // there is no per-statement rule table, so this reader is always empty.
    return java.util.Collections.emptyList();
  }

  private MErasurePolicyBinding convertToMErasurePolicyBinding(
      org.apache.hadoop.hive.metastore.api.ErasurePolicyBinding b) {
    if (b == null) {
      return null;
    }
    return new MErasurePolicyBinding(b.getTblId(), b.getColumnName(), b.getSchemaField(),
        b.getRowLocator(),
        b.getColumnFormat() == null ? null : b.getColumnFormat().name(),
        b.getResolutionMode() == null ? null : b.getResolutionMode().name(),
        b.getCreatedBy(), b.getCreatedTs());
  }

  private org.apache.hadoop.hive.metastore.api.ErasurePolicyBinding convertToErasurePolicyBinding(
      MErasurePolicyBinding m) {
    if (m == null) {
      return null;
    }
    org.apache.hadoop.hive.metastore.api.ErasurePolicyBinding b =
        new org.apache.hadoop.hive.metastore.api.ErasurePolicyBinding();
    b.setBindingId(jdoId(m));
    b.setTblId(m.getTblId());
    b.setColumnName(m.getColumnName());
    b.setSchemaField(m.getSchemaField());
    b.setRowLocator(m.getRowLocator());
    if (m.getColumnFormat() != null) {
      b.setColumnFormat(org.apache.hadoop.hive.metastore.api.ColumnInternalFormat.valueOf(m.getColumnFormat()));
    }
    if (m.getResolutionMode() != null) {
      b.setResolutionMode(org.apache.hadoop.hive.metastore.api.PolicyResolutionMode.valueOf(m.getResolutionMode()));
    }
    b.setCreatedBy(m.getCreatedBy());
    b.setCreatedTs(m.getCreatedTs());
    return b;
  }

  @Override
  public org.apache.hadoop.hive.metastore.api.ErasurePolicyBinding addErasurePolicyBinding(
      org.apache.hadoop.hive.metastore.api.ErasurePolicyBinding binding)
      throws InvalidObjectException, MetaException {
    boolean committed = false;
    try {
      openTransaction();
      MErasurePolicyBinding m = convertToMErasurePolicyBinding(binding);
      pm.makePersistent(m);
      pm.flush();
      org.apache.hadoop.hive.metastore.api.ErasurePolicyBinding out = convertToErasurePolicyBinding(m);
      committed = commitTransaction();
      return out;
    } finally {
      if (!committed) {
        rollbackTransaction();
      }
    }
  }

  @Override
  public org.apache.hadoop.hive.metastore.api.ErasurePolicyBinding getErasurePolicyBinding(long tblId,
      String columnName) throws NoSuchObjectException, MetaException {
    boolean committed = false;
    Query query = null;
    try {
      openTransaction();
      query = pm.newQuery(MErasurePolicyBinding.class, "tblId == p1 && columnName == p2");
      query.declareParameters("long p1, java.lang.String p2");
      query.setUnique(true);
      MErasurePolicyBinding m = (MErasurePolicyBinding) query.execute(tblId, columnName);
      if (m == null) {
        throw new NoSuchObjectException(
            "binding for tblId=" + tblId + " column=" + columnName + " not found");
      }
      org.apache.hadoop.hive.metastore.api.ErasurePolicyBinding out = convertToErasurePolicyBinding(m);
      committed = commitTransaction();
      return out;
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  @Override
  public void dropErasurePolicyBinding(long bindingId) throws NoSuchObjectException, MetaException {
    boolean committed = false;
    try {
      openTransaction();
      MErasurePolicyBinding m;
      try {
        m = pm.getObjectById(MErasurePolicyBinding.class, bindingId);
      } catch (JDOObjectNotFoundException e) {
        throw new NoSuchObjectException("binding id=" + bindingId + " not found");
      }
      pm.deletePersistent(m);
      committed = commitTransaction();
    } finally {
      if (!committed) {
        rollbackTransaction();
      }
    }
  }

  @Override
  public void updateErasurePolicyBindingSettings(long bindingId,
      org.apache.hadoop.hive.metastore.api.PolicyResolutionMode resolutionMode,
      org.apache.hadoop.hive.metastore.api.ColumnInternalFormat columnFormat)
      throws NoSuchObjectException, MetaException {
    boolean committed = false;
    Query bindQ = null;
    try {
      openTransaction();
      final MErasurePolicyBinding m = lockBindingForUpdate(bindingId);
      if (resolutionMode != null) {
        m.setResolutionMode(resolutionMode.name());
      }
      if (columnFormat != null) {
        m.setColumnFormat(columnFormat.name());
      }
      committed = commitTransaction();
    } finally {
      if (bindQ != null) bindQ.closeAll();
      if (!committed) {
        rollbackTransaction();
      }
    }
  }

  /**
   * Acquires a write-lock on the {@code MErasurePolicyBinding} row for the
   * given {@code bindingId} within the current transaction. Concurrent
   * ATTACH/DETACH/ACTIVATE operations on the same binding row serialise at
   * the database level rather than racing.
   * <p>
   * Implementation uses a JDO {@code Query} with {@code setSerializeRead(true)},
   * which DataNucleus translates to {@code SELECT ... FOR UPDATE} (or the
   * backend-specific equivalent) at the JDBC layer. The selection is by full
   * scan of the binding table; in practice the table size is bounded by the
   * number of governed (table, column) pairs and the full scan is fast.
   */
  private MErasurePolicyBinding lockBindingForUpdate(final long bindingId)
      throws NoSuchObjectException {
    Query q = null;
    try {
      q = pm.newQuery(MErasurePolicyBinding.class);
      q.setSerializeRead(true);
      @SuppressWarnings("unchecked")
      final List<MErasurePolicyBinding> all = (List<MErasurePolicyBinding>) q.execute();
      for (MErasurePolicyBinding b : all) {
        if (jdoId(b) == bindingId) {
          return b;
        }
      }
    } finally {
      if (q != null) q.closeAll();
    }
    throw new NoSuchObjectException("binding id=" + bindingId + " not found");
  }

  @Override
  public void attachPolicyToBinding(long bindingId, long policyId, int ordinal)
      throws InvalidObjectException, MetaException {
    boolean committed = false;
    try {
      openTransaction();
      final MErasurePolicyBinding binding;
      final MErasurePolicy policy;
      try {
        binding = lockBindingForUpdate(bindingId);
        policy = pm.getObjectById(MErasurePolicy.class, policyId);
      } catch (NoSuchObjectException | JDOObjectNotFoundException e) {
        throw new InvalidObjectException(
            "binding or policy not found for binding=" + bindingId + " policy=" + policyId);
      }
      pm.makePersistent(new MErasurePolicyBindingMember(binding, policy, ordinal));
      committed = commitTransaction();
    } finally {
      if (!committed) {
        rollbackTransaction();
      }
    }
  }

  @Override
  public void detachPolicyFromBinding(long bindingId, long policyId)
      throws NoSuchObjectException, MetaException {
    boolean committed = false;
    Query query = null;
    try {
      openTransaction();
      final MErasurePolicyBinding binding = lockBindingForUpdate(bindingId);
      final MErasurePolicy policy;
      try {
        policy = pm.getObjectById(MErasurePolicy.class, policyId);
      } catch (JDOObjectNotFoundException e) {
        throw new NoSuchObjectException(
            "policy id=" + policyId + " not found");
      }
      query = pm.newQuery(MErasurePolicyBindingMember.class, "binding == b1 && policy == p1");
      query.declareParameters(MErasurePolicyBinding.class.getName() + " b1, "
          + MErasurePolicy.class.getName() + " p1");
      query.setUnique(true);
      MErasurePolicyBindingMember m =
          (MErasurePolicyBindingMember) query.execute(binding, policy);
      if (m == null) {
        throw new NoSuchObjectException(
            "binding member not found for binding=" + bindingId + " policy=" + policyId);
      }
      pm.deletePersistent(m);
      committed = commitTransaction();
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  @Override
  public List<org.apache.hadoop.hive.metastore.api.ErasurePolicyBindingMember> getBindingMembers(
      long bindingId) throws NoSuchObjectException, MetaException {
    boolean committed = false;
    Query query = null;
    List<org.apache.hadoop.hive.metastore.api.ErasurePolicyBindingMember> out = new ArrayList<>();
    try {
      openTransaction();
      MErasurePolicyBinding binding;
      try {
        binding = pm.getObjectById(MErasurePolicyBinding.class, bindingId);
      } catch (JDOObjectNotFoundException e) {
        throw new NoSuchObjectException("binding id=" + bindingId + " not found");
      }
      query = pm.newQuery(MErasurePolicyBindingMember.class, "binding == b1");
      query.declareParameters(MErasurePolicyBinding.class.getName() + " b1");
      query.setOrdering("ordinal ascending");
      List<MErasurePolicyBindingMember> ms =
          (List<MErasurePolicyBindingMember>) query.execute(binding);
      for (MErasurePolicyBindingMember m : ms) {
        org.apache.hadoop.hive.metastore.api.ErasurePolicyBindingMember mem =
            new org.apache.hadoop.hive.metastore.api.ErasurePolicyBindingMember();
        mem.setBindingId(bindingId);
        mem.setPolicyId(m.getPolicy() == null ? 0L : jdoId(m.getPolicy()));
        mem.setOrdinal(m.getOrdinal());
        out.add(mem);
      }
      committed = commitTransaction();
      return out;
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  private MErasurePolicyBindingResolved convertToMBindingResolved(MErasurePolicyBinding binding,
      org.apache.hadoop.hive.metastore.api.ErasurePolicyBindingResolved r) {
    return new MErasurePolicyBindingResolved(binding, r.getSchemaValue(), r.getFieldPath(),
        r.getAction() == null ? null : r.getAction().name(),
        r.getLiteralValue(),
        r.getLiteralType() == null ? null : r.getLiteralType().name(),
        r.getParams(), r.getContributingPolicies(), r.getResolutionNote());
  }

  private org.apache.hadoop.hive.metastore.api.ErasurePolicyBindingResolved convertToBindingResolved(
      MErasurePolicyBindingResolved m) {
    org.apache.hadoop.hive.metastore.api.ErasurePolicyBindingResolved r =
        new org.apache.hadoop.hive.metastore.api.ErasurePolicyBindingResolved();
    r.setResolvedId(jdoId(m));
    r.setBindingId(m.getBinding() == null ? 0L : jdoId(m.getBinding()));
    r.setSchemaValue(m.getSchemaValue());
    r.setFieldPath(m.getFieldPath());
    if (m.getAction() != null) {
      r.setAction(org.apache.hadoop.hive.metastore.api.PolicyActionKind.valueOf(m.getAction()));
    }
    r.setLiteralValue(m.getLiteralValue());
    if (m.getLiteralType() != null) {
      r.setLiteralType(org.apache.hadoop.hive.metastore.api.PolicyLiteralKind.valueOf(m.getLiteralType()));
    }
    r.setParams(m.getParams());
    r.setContributingPolicies(m.getContributingPolicies());
    r.setResolutionNote(m.getResolutionNote());
    return r;
  }

  @Override
  public void replaceBindingResolvedRules(long bindingId,
      List<org.apache.hadoop.hive.metastore.api.ErasurePolicyBindingResolved> resolved)
      throws NoSuchObjectException, MetaException {
    boolean committed = false;
    Query query = null;
    try {
      openTransaction();
      final MErasurePolicyBinding binding = lockBindingForUpdate(bindingId);
      query = pm.newQuery(MErasurePolicyBindingResolved.class, "binding == b1");
      query.declareParameters(MErasurePolicyBinding.class.getName() + " b1");
      query.deletePersistentAll(binding);
      if (resolved != null) {
        for (org.apache.hadoop.hive.metastore.api.ErasurePolicyBindingResolved r : resolved) {
          pm.makePersistent(convertToMBindingResolved(binding, r));
        }
      }
      committed = commitTransaction();
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  @Override
  public List<org.apache.hadoop.hive.metastore.api.ErasurePolicyBindingResolved> getBindingResolvedRules(
      long bindingId) throws NoSuchObjectException, MetaException {
    boolean committed = false;
    Query query = null;
    List<org.apache.hadoop.hive.metastore.api.ErasurePolicyBindingResolved> out = new ArrayList<>();
    try {
      openTransaction();
      MErasurePolicyBinding binding;
      try {
        binding = pm.getObjectById(MErasurePolicyBinding.class, bindingId);
      } catch (JDOObjectNotFoundException e) {
        throw new NoSuchObjectException("binding id=" + bindingId + " not found");
      }
      query = pm.newQuery(MErasurePolicyBindingResolved.class, "binding == b1");
      query.declareParameters(MErasurePolicyBinding.class.getName() + " b1");
      List<MErasurePolicyBindingResolved> ms =
          (List<MErasurePolicyBindingResolved>) query.execute(binding);
      for (MErasurePolicyBindingResolved m : ms) {
        out.add(convertToBindingResolved(m));
      }
      committed = commitTransaction();
      return out;
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  private org.apache.hadoop.hive.metastore.api.ErasurePolicyLifecycleEvent convertToLifecycleEvent(
      MErasurePolicyLifecycleEvent m) {
    org.apache.hadoop.hive.metastore.api.ErasurePolicyLifecycleEvent e =
        new org.apache.hadoop.hive.metastore.api.ErasurePolicyLifecycleEvent();
    e.setEventId(jdoId(m));
    e.setVersionId(m.getVersion() == null ? 0L : jdoId(m.getVersion()));
    if (m.getEventType() != null) {
      e.setEventType(
          org.apache.hadoop.hive.metastore.api.PolicyLifecycleEventType.valueOf(m.getEventType()));
    }
    e.setPrincipal(m.getPrincipal());
    e.setEventTs(m.getEventTs());
    e.setNote(m.getNote());
    if (m.getConflictClass() != null) {
      e.setConflictClass(
          org.apache.hadoop.hive.metastore.api.PolicyConflictClass.valueOf(m.getConflictClass()));
    }
    if (m.getBinding() != null) {
      e.setBindingId(jdoId(m.getBinding()));
    }
    return e;
  }

  @Override
  public void recordLifecycleEvent(org.apache.hadoop.hive.metastore.api.ErasurePolicyLifecycleEvent evt)
      throws MetaException {
    boolean committed = false;
    try {
      openTransaction();
      MErasurePolicyVersion version = null;
      try {
        version = pm.getObjectById(MErasurePolicyVersion.class, evt.getVersionId());
      } catch (JDOObjectNotFoundException e) {
        throw new MetaException("erasure policy version id=" + evt.getVersionId() + " not found");
      }
      MErasurePolicyBinding binding = null;
      if (evt.isSetBindingId() && evt.getBindingId() > 0) {
        try {
          binding = pm.getObjectById(MErasurePolicyBinding.class, evt.getBindingId());
        } catch (JDOObjectNotFoundException e) {
          binding = null;
        }
      }
      MErasurePolicyLifecycleEvent m = new MErasurePolicyLifecycleEvent(version,
          evt.getEventType() == null ? null : evt.getEventType().name(),
          evt.getPrincipal(), evt.getEventTs(), evt.getNote(),
          evt.getConflictClass() == null ? null : evt.getConflictClass().name(),
          binding);
      pm.makePersistent(m);
      committed = commitTransaction();
    } finally {
      if (!committed) {
        rollbackTransaction();
      }
    }
  }

  @Override
  public List<org.apache.hadoop.hive.metastore.api.ErasurePolicyLifecycleEvent> getLifecycleEventsForPolicy(
      String policyName, long fromTs, long untilTs) throws NoSuchObjectException, MetaException {
    boolean committed = false;
    Query query = null;
    List<org.apache.hadoop.hive.metastore.api.ErasurePolicyLifecycleEvent> out = new ArrayList<>();
    try {
      openTransaction();
      MErasurePolicy policy = getMErasurePolicy(policyName);
      if (policy == null) {
        throw new NoSuchObjectException("policy " + policyName + " not found");
      }
      query = pm.newQuery(MErasurePolicyLifecycleEvent.class,
          "version.policy.policyName == p1 && eventTs >= p2 && eventTs <= p3");
      query.declareParameters("java.lang.String p1, long p2, long p3");
      query.setOrdering("eventTs ascending");
      List<MErasurePolicyLifecycleEvent> ms = (List<MErasurePolicyLifecycleEvent>) query.execute(
          normalizeIdentifier(policyName), fromTs, untilTs);
      for (MErasurePolicyLifecycleEvent m : ms) {
        out.add(convertToLifecycleEvent(m));
      }
      committed = commitTransaction();
      return out;
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  @Override
  public List<org.apache.hadoop.hive.metastore.api.ErasurePolicyLifecycleEvent> getLifecycleEventsForBinding(
      long bindingId, long fromTs, long untilTs) throws NoSuchObjectException, MetaException {
    boolean committed = false;
    Query query = null;
    List<org.apache.hadoop.hive.metastore.api.ErasurePolicyLifecycleEvent> out = new ArrayList<>();
    try {
      openTransaction();
      MErasurePolicyBinding binding;
      try {
        binding = pm.getObjectById(MErasurePolicyBinding.class, bindingId);
      } catch (JDOObjectNotFoundException e) {
        throw new NoSuchObjectException("binding id=" + bindingId + " not found");
      }
      query = pm.newQuery(MErasurePolicyLifecycleEvent.class,
          "binding == b1 && eventTs >= p2 && eventTs <= p3");
      query.declareParameters(MErasurePolicyBinding.class.getName() + " b1, long p2, long p3");
      query.setOrdering("eventTs ascending");
      List<MErasurePolicyLifecycleEvent> ms =
          (List<MErasurePolicyLifecycleEvent>) query.execute(binding, fromTs, untilTs);
      for (MErasurePolicyLifecycleEvent m : ms) {
        out.add(convertToLifecycleEvent(m));
      }
      committed = commitTransaction();
      return out;
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  @Override
  public List<org.apache.hadoop.hive.metastore.api.ErasurePolicyLifecycleEvent> getAttachRejectedEvents(
      long fromTs, long untilTs) throws MetaException {
    boolean committed = false;
    Query query = null;
    List<org.apache.hadoop.hive.metastore.api.ErasurePolicyLifecycleEvent> out = new ArrayList<>();
    try {
      openTransaction();
      query = pm.newQuery(MErasurePolicyLifecycleEvent.class,
          "eventType == p1 && eventTs >= p2 && eventTs <= p3");
      query.declareParameters("java.lang.String p1, long p2, long p3");
      query.setOrdering("eventTs ascending");
      List<MErasurePolicyLifecycleEvent> ms =
          (List<MErasurePolicyLifecycleEvent>) query.execute("ATTACH_REJECTED", fromTs, untilTs);
      for (MErasurePolicyLifecycleEvent m : ms) {
        out.add(convertToLifecycleEvent(m));
      }
      committed = commitTransaction();
      return out;
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  private org.apache.hadoop.hive.metastore.api.ErasureRunAudit convertToRunAudit(MErasureRunAudit m) {
    org.apache.hadoop.hive.metastore.api.ErasureRunAudit r =
        new org.apache.hadoop.hive.metastore.api.ErasureRunAudit();
    r.setRunId(jdoId(m));
    r.setTblId(m.getTblId());
    r.setColumnName(m.getColumnName());
    if (m.getBinding() != null) {
      r.setBindingId(jdoId(m.getBinding()));
    }
    r.setPrincipal(m.getPrincipal());
    r.setStartedTs(m.getStartedTs());
    if (m.getCompletedTs() != null) {
      r.setCompletedTs(m.getCompletedTs());
    }
    r.setIdentityValues(m.getIdentityValues());
    r.setPolicyVersions(m.getPolicyVersions());
    if (m.getResolvedRulesSnapshotId() != null) {
      r.setResolvedRulesSnapshotId(m.getResolvedRulesSnapshotId());
    }
    if (m.getFilesRewritten() != null) {
      r.setFilesRewritten(m.getFilesRewritten());
    }
    if (m.getBytesBefore() != null) {
      r.setBytesBefore(m.getBytesBefore());
    }
    if (m.getBytesAfter() != null) {
      r.setBytesAfter(m.getBytesAfter());
    }
    if (m.getStatus() != null) {
      r.setStatus(org.apache.hadoop.hive.metastore.api.ErasureRunStatus.valueOf(m.getStatus()));
    }
    if (m.getMatchesInspected() != null) {
      r.setMatchesInspected(m.getMatchesInspected());
    }
    if (m.getMatchesRedacted() != null) {
      r.setMatchesRedacted(m.getMatchesRedacted());
    }
    if (m.getMatchesFlagged() != null) {
      r.setMatchesFlagged(m.getMatchesFlagged());
    }
    if (m.getReleaseReason() != null) {
      r.setReleaseReason(m.getReleaseReason());
    }
    return r;
  }

  @Override
  public void recordErasureRun(org.apache.hadoop.hive.metastore.api.ErasureRunAudit run)
      throws MetaException {
    // Completion-patch path: the post-execution hook re-issues a minimal struct
    // carrying only the gathered filesRewritten count to stamp the existing
    // (tblId, startedTs) row written at run start. Gated on isSetFilesRewritten
    // so every other caller (start INITIATED, RELEASE, EXTRACT) -- none of which
    // set it -- keeps the original insert + identity-child-row behaviour and is
    // byte-for-byte unchanged.
    if (run.isSetFilesRewritten()) {
      patchRunFilesRewritten(run.getTblId(), run.getStartedTs(), run.getFilesRewritten());
      return;
    }
    boolean committed = false;
    try {
      openTransaction();
      MErasurePolicyBinding binding = null;
      if (run.getBindingId() > 0) {
        try {
          binding = pm.getObjectById(MErasurePolicyBinding.class, run.getBindingId());
        } catch (JDOObjectNotFoundException e) {
          binding = null;
        }
      }
      MErasureRunAudit m = new MErasureRunAudit(run.getTblId(), run.getColumnName(), binding,
          run.getPrincipal(), run.getStartedTs(),
          run.isSetCompletedTs() ? run.getCompletedTs() : null,
          run.getIdentityValues(), run.getPolicyVersions(),
          run.isSetResolvedRulesSnapshotId() ? run.getResolvedRulesSnapshotId() : null,
          run.isSetFilesRewritten() ? run.getFilesRewritten() : null,
          run.isSetBytesBefore() ? run.getBytesBefore() : null,
          run.isSetBytesAfter() ? run.getBytesAfter() : null,
          run.getStatus() == null ? null : run.getStatus().name());
      if (run.isSetReleaseReason()) {
        m.setReleaseReason(run.getReleaseReason());
      }
      pm.makePersistent(m);
      // Normalised identity index: persist one child row per distinct
      // identity value (the serialised set is comma-joined), so AUDIT BY
      // IDENTITY VALUES is an indexed exact-match lookup rather than a
      // substring scan of the parent's identityValues CLOB.
      final String iv = run.getIdentityValues();
      if (iv != null && !iv.isEmpty()) {
        pm.flush();                       // assign the parent run's RUN_ID
        final long runId = jdoId(m);
        final Set<String> distinct = new LinkedHashSet<>();
        for (final String v : iv.split(",")) {
          final String t = v.trim();
          if (!t.isEmpty()) {
            distinct.add(t);
          }
        }
        insertRunAuditIdentities(runId, distinct);
      }
      committed = commitTransaction();
    } finally {
      if (!committed) {
        rollbackTransaction();
      }
    }
  }

  /** Above this many identity values the child rows are written as JDBC batches. */
  private static final int ERAI_BATCH_THRESHOLD = 256;
  private static final int ERAI_BATCH_SIZE = 5000;

  /**
   * Persist the per-identity child rows of one erasure run. Small sets go through JDO as
   * before. A large batch (an ERASE over 10^5..10^6 identities) would cost one statement
   * round trip per identity that way, which makes the audit write the dominant cost of
   * the whole command, so it is written with batched inserts on the transaction's own
   * connection instead. The row ids are reserved as one contiguous range by advancing the
   * class's SEQUENCE_TABLE row inside this transaction: the DataNucleus generator hands
   * out ids in small blocks with a datastore round trip per block, which at 10^6 rows
   * costs far more than the inserts themselves. Ids below the stored NEXT_VAL are already
   * owned by the generator, so the reserved range cannot overlap what it has cached, and
   * both paths keep drawing from the same id space.
   */
  private void insertRunAuditIdentities(final long runId, final Set<String> values)
      throws MetaException {
    if (values.size() <= ERAI_BATCH_THRESHOLD) {
      for (final String v : values) {
        pm.makePersistent(new MErasureRunAuditIdentity(runId, v));
      }
      return;
    }
    pm.flush();
    final JDOConnection jdoConn = pm.getDataStoreConnection();
    try {
      final Connection conn = (Connection) jdoConn.getNativeConnection();
      try (PreparedStatement ps = conn.prepareStatement(
          "INSERT INTO \"ERASURE_RUN_AUDIT_IDENTITY\" (\"ERAI_ID\", \"RUN_ID\", \"IDENTITY_VALUE\")"
              + " VALUES (?, ?, ?)")) {
        long nextId = reserveIdRange(conn, MErasureRunAuditIdentity.class, values.size());
        int pending = 0;
        for (final String v : values) {
          ps.setLong(1, nextId++);
          ps.setLong(2, runId);
          ps.setString(3, v);
          ps.addBatch();
          if (++pending == ERAI_BATCH_SIZE) {
            ps.executeBatch();
            pending = 0;
          }
        }
        if (pending > 0) {
          ps.executeBatch();
        }
      }
    } catch (SQLException e) {
      throw new MetaException("recordErasureRun: batched insert of " + values.size()
          + " identity rows for run " + runId + " failed: " + e.getMessage());
    } finally {
      jdoConn.close();
    }
  }

  /**
   * Reserve {@code count} consecutive datastore ids for {@code modelClass} by advancing its
   * SEQUENCE_TABLE row on the given (transactional) connection; returns the first id.
   */
  private long reserveIdRange(final Connection conn, final Class<?> modelClass, final int count)
      throws SQLException, MetaException {
    final String name = modelClass.getName();
    for (int attempt = 0; attempt < 2; attempt++) {
      try (PreparedStatement sel = conn.prepareStatement(
          "SELECT \"NEXT_VAL\" FROM \"SEQUENCE_TABLE\" WHERE \"SEQUENCE_NAME\" = ? FOR UPDATE")) {
        sel.setString(1, name);
        try (ResultSet rs = sel.executeQuery()) {
          if (rs.next()) {
            final long first = rs.getLong(1);
            try (PreparedStatement upd = conn.prepareStatement(
                "UPDATE \"SEQUENCE_TABLE\" SET \"NEXT_VAL\" = ? WHERE \"SEQUENCE_NAME\" = ?")) {
              upd.setLong(1, first + count);
              upd.setString(2, name);
              upd.executeUpdate();
            }
            return first;
          }
        }
      }
      // No sequence row yet: the first generated id creates it. Take one from the
      // generator (it is simply skipped) and read the row again.
      MetastoreDirectSqlUtils.getModelIdentity(pm, modelClass);
    }
    throw new MetaException("no SEQUENCE_TABLE row for " + name);
  }

  /**
   * Stamp the gathered count of rewritten base files onto the audit row
   * identified by the natural key (tblId, startedTs). Matches the same row the
   * start-time recordErasureRun inserted; a missing row (the run was never
   * started, or was already pruned) is logged and ignored because the file
   * count is a best-effort enrichment, not the audit-of-record itself.
   */
  private void patchRunFilesRewritten(long tblId, long startedTs, int filesRewritten)
      throws MetaException {
    boolean committed = false;
    Query query = null;
    try {
      openTransaction();
      query = pm.newQuery(MErasureRunAudit.class, "tblId == p1 && startedTs == p2");
      query.declareParameters("long p1, long p2");
      query.setUnique(true);
      final MErasureRunAudit m = (MErasureRunAudit) query.execute(tblId, startedTs);
      if (m != null) {
        m.setFilesRewritten(filesRewritten);
      } else {
        LOG.warn("recordErasureRun(filesRewritten={}): no MErasureRunAudit for tblId={} startedTs={}"
            + " -- the file count is dropped", filesRewritten, tblId, startedTs);
      }
      committed = commitTransaction();
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  @Override
  public void updateErasureRunCompletion(long tblId, long startedTs, long completedTs,
      org.apache.hadoop.hive.metastore.api.ErasureRunStatus status,
      long matchesInspected, long matchesRedacted, long matchesFlagged)
      throws NoSuchObjectException, MetaException {
    boolean committed = false;
    Query query = null;
    try {
      openTransaction();
      query = pm.newQuery(MErasureRunAudit.class, "tblId == p1 && startedTs == p2");
      query.declareParameters("long p1, long p2");
      query.setUnique(true);
      final MErasureRunAudit m = (MErasureRunAudit) query.execute(tblId, startedTs);
      if (m == null) {
        throw new NoSuchObjectException(
            "no MErasureRunAudit for tblId=" + tblId + " startedTs=" + startedTs);
      }
      m.setCompletedTs(completedTs);
      if (status != null) {
        m.setStatus(status.name());
      }
      // INSPECT/FLAG counters: only persist when non-zero so legacy
      // runs that did not aggregate match counts stay null in the audit
      // row rather than reporting a spurious zero.
      if (matchesInspected > 0) m.setMatchesInspected(matchesInspected);
      if (matchesRedacted > 0)  m.setMatchesRedacted(matchesRedacted);
      if (matchesFlagged > 0)   m.setMatchesFlagged(matchesFlagged);
      committed = commitTransaction();
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  @Override
  public List<org.apache.hadoop.hive.metastore.api.ErasureRunAudit> getErasureRunsForTable(long tblId,
      long fromTs, long untilTs, String byUser, String forIdentity) throws MetaException {
    boolean committed = false;
    Query query = null;
    List<org.apache.hadoop.hive.metastore.api.ErasureRunAudit> out = new ArrayList<>();
    try {
      openTransaction();
      // Wildcard convention: tblId == 0 drops the per-table filter so
      // the same JDO query backs both the per-table reviewer view and the
      // subject-keyed inverse audit (AUDIT BY IDENTITY VALUES). The MErasureRunAudit
      // schema assigns real DB-resolved table ids (always >0), so 0 is
      // unambiguous as a wildcard.
      if (forIdentity != null && !forIdentity.isEmpty()) {
        // Subject-keyed path: indexed exact-match lookup on the
        // normalised ERASURE_RUN_AUDIT_IDENTITY child table to collect the
        // distinct run ids that targeted the value, then fetch those parent
        // runs by id and apply the table/time/user filters. Exact equality
        // fixes the substring mis-match the serialised-column scan had (e.g.
        // '1001' matching '10012').
        query = pm.newQuery(MErasureRunAuditIdentity.class, "identityValue == pIdent");
        query.declareParameters("java.lang.String pIdent");
        List<MErasureRunAuditIdentity> ids =
            (List<MErasureRunAuditIdentity>) query.execute(forIdentity);
        final Set<Long> runIds = new LinkedHashSet<>();
        for (final MErasureRunAuditIdentity idRow : ids) {
          runIds.add(idRow.getRunId());
        }
        final List<MErasureRunAudit> matched = new ArrayList<>();
        for (final Long rid : runIds) {
          final MErasureRunAudit m;
          try {
            m = pm.getObjectById(MErasureRunAudit.class, rid);
          } catch (JDOObjectNotFoundException e) {
            continue;                                 // append-only: should not happen
          }
          if (m.getStartedTs() >= fromTs && m.getStartedTs() <= untilTs
              && (tblId == 0L || m.getTblId() == tblId)
              && (byUser == null || byUser.isEmpty() || byUser.equals(m.getPrincipal()))) {
            matched.add(m);
          }
        }
        matched.sort((x, y) -> Long.compare(x.getStartedTs(), y.getStartedTs()));
        for (final MErasureRunAudit m : matched) {
          out.add(convertToRunAudit(m));
        }
      } else {
        StringBuilder filter = new StringBuilder("startedTs >= p2 && startedTs <= p3");
        StringBuilder params = new StringBuilder("long p2, long p3");
        List<Object> args = new ArrayList<>();
        args.add(fromTs);
        args.add(untilTs);
        if (tblId != 0L) {
          filter.append(" && tblId == pTbl");
          params.append(", long pTbl");
          args.add(tblId);
        }
        if (byUser != null && !byUser.isEmpty()) {
          filter.append(" && principal == pUser");
          params.append(", java.lang.String pUser");
          args.add(byUser);
        }
        query = pm.newQuery(MErasureRunAudit.class, filter.toString());
        query.declareParameters(params.toString());
        query.setOrdering("startedTs ascending");
        List<MErasureRunAudit> ms = (List<MErasureRunAudit>) query.executeWithArray(args.toArray());
        for (MErasureRunAudit m : ms) {
          out.add(convertToRunAudit(m));
        }
      }
      committed = commitTransaction();
      return out;
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  // ===========================================================================
  // ERASE FROM TABLE per-table run-lock (manual-release model).
  //
  // One MErasureRunLock row per tblId. Acquire is allowed only when no row
  // with status RUNNING exists for the table. Release happens either by the
  // run on clean exit (status -> COMPLETED) or by an explicit RELEASE ERASURE
  // LOCK command (status -> RELEASED or FORCE_RELEASED).
  // ===========================================================================

  /**
   * Acquire the per-table lock for tblId. Returns the new MErasureRunLock
   * row on success; throws if another run already holds it.
   *
   * @throws MetaException if a lock with status RUNNING already exists for
   *         this table; the message names the runId and principal holding
   *         it so the caller can surface a clear error to the operator.
   */
  @Override
  public MErasureRunLock acquireErasureRunLock(long tblId, long runId, String principal)
      throws MetaException {
    boolean committed = false;
    Query query = null;
    try {
      openTransaction();
      // Look up any prior row for this tblId (RUNNING or terminal).
      // tblId is the application-identity PK, so at most one row exists.
      query = pm.newQuery(MErasureRunLock.class, "tblId == p1");
      query.declareParameters("long p1");
      query.setUnique(true);
      // Take SELECT ... FOR UPDATE on the lock row so a contending acquire blocks
      // until this transaction commits. Without it the terminal-row takeover path
      // (read a COMPLETED/RELEASED row, rewrite it to RUNNING in place) is a
      // check-then-act race: two callers both read the same non-RUNNING row, both
      // pass the !RUNNING test, and both claim the lock against the same table.
      // The cold-start path (no prior row) still relies on the tblId primary key
      // to reject the losing INSERT. Matches the locking-read pattern used for the
      // other serialised metastore reads in this class.
      query.setSerializeRead(true);
      MErasureRunLock existing = (MErasureRunLock) query.execute(tblId);

      if (existing != null
          && MErasureRunLock.STATUS_RUNNING.equals(existing.getStatus())) {
        throw new MetaException("erasure run lock for tblId=" + tblId
            + " is held by runId=" + existing.getRunId()
            + " (principal=" + existing.getPrincipal()
            + ", started=" + existing.getStartedTs() + ")");
      }

      MErasureRunLock m;
      if (existing != null) {
        // Terminal-status row exists (COMPLETED, RELEASED, FORCE_RELEASED).
        // Update in place: re-purposing the row avoids the JDO PK conflict
        // that arises from deletePersistentAll + makePersistent in the
        // same transaction (DataNucleus marks the row for deletion but
        // doesn't flush before the new makePersistent observes a PK
        // collision in the L1 cache, silently rolling back the commit).
        // The per-run audit history is preserved in MErasureRunAudit, not
        // here, so overwriting is fine for the active-lock snapshot.
        existing.setRunId(runId);
        existing.setPrincipal(principal);
        existing.setStartedTs(System.currentTimeMillis());
        existing.setStatus(MErasureRunLock.STATUS_RUNNING);
        existing.setCompletedTs(null);
        existing.setReleasedBy(null);
        existing.setReleasedTs(null);
        existing.setReleaseReason(null);
        m = existing;
      } else {
        m = new MErasureRunLock(tblId, runId, principal,
            System.currentTimeMillis(), MErasureRunLock.STATUS_RUNNING);
        pm.makePersistent(m);
      }
      committed = commitTransaction();
      return m;
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  /** Read the current lock state for the table, or null if none. */
  @Override
  public MErasureRunLock getErasureRunLock(long tblId) {
    boolean committed = false;
    Query query = null;
    try {
      openTransaction();
      query = pm.newQuery(MErasureRunLock.class, "tblId == p1");
      query.declareParameters("long p1");
      query.setUnique(true);
      MErasureRunLock m = (MErasureRunLock) query.execute(tblId);
      committed = commitTransaction();
      return m;
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  /**
   * Mark the lock as released by the run on clean completion. The runId
   * must match the holder; otherwise the call is a no-op (used to detect
   * a previously-stolen lock).
   *
   * @return true if the lock row was found and matched the runId.
   */
  @Override
  public boolean completeErasureRunLock(long tblId, long runId) {
    boolean committed = false;
    Query query = null;
    try {
      openTransaction();
      query = pm.newQuery(MErasureRunLock.class,
          "tblId == p1 && runId == p2 && status == p3");
      query.declareParameters("long p1, long p2, java.lang.String p3");
      query.setUnique(true);
      MErasureRunLock m = (MErasureRunLock) query.execute(
          tblId, runId, MErasureRunLock.STATUS_RUNNING);
      boolean matched = (m != null);
      if (matched) {
        m.setCompletedTs(System.currentTimeMillis());
        m.setStatus(MErasureRunLock.STATUS_COMPLETED);
      }
      committed = commitTransaction();
      return matched;
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  /**
   * Manually release the lock via RELEASE ERASURE LOCK. The {@code force}
   * flag distinguishes RELEASED (.anon.tmp safety check passed at the
   * caller) from FORCE_RELEASED (caller bypassed the check).
   *
   * @throws NoSuchObjectException if no RUNNING lock exists for the
   *         table; the operator's release attempt is then a no-op and
   *         should be surfaced as an error.
   */
  @Override
  public MErasureRunLock manuallyReleaseErasureRunLock(long tblId, String releasedBy,
      String releaseReason, boolean force)
      throws NoSuchObjectException, MetaException {
    boolean committed = false;
    Query query = null;
    try {
      openTransaction();
      query = pm.newQuery(MErasureRunLock.class,
          "tblId == p1 && status == p2");
      query.declareParameters("long p1, java.lang.String p2");
      query.setUnique(true);
      MErasureRunLock m = (MErasureRunLock) query.execute(
          tblId, MErasureRunLock.STATUS_RUNNING);
      if (m == null) {
        throw new NoSuchObjectException(
            "no RUNNING erasure run lock for tblId=" + tblId);
      }
      m.setReleasedBy(releasedBy);
      m.setReleasedTs(System.currentTimeMillis());
      m.setReleaseReason(releaseReason);
      m.setStatus(force
          ? MErasureRunLock.STATUS_FORCE_RELEASED
          : MErasureRunLock.STATUS_RELEASED);
      committed = commitTransaction();
      return m;
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  @Override
  public java.util.List<MErasureRunLock> listErasureRunLocks() {
    boolean committed = false;
    Query query = null;
    try {
      openTransaction();
      query = pm.newQuery(MErasureRunLock.class);
      query.setOrdering("startedTs descending");
      @SuppressWarnings("unchecked")
      java.util.List<MErasureRunLock> rows = (java.util.List<MErasureRunLock>) query.execute();
      // Detach so the caller can read the rows after the PM is closed.
      java.util.List<MErasureRunLock> detached = new java.util.ArrayList<>(rows.size());
      for (MErasureRunLock m : rows) {
        detached.add(pm.detachCopy(m));
      }
      committed = commitTransaction();
      return detached;
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  private org.apache.hadoop.hive.metastore.api.PolicyPriv convertToPolicyPriv(MPolicyPriv m) {
    org.apache.hadoop.hive.metastore.api.PolicyPriv p =
        new org.apache.hadoop.hive.metastore.api.PolicyPriv();
    p.setPolicyPrivId(jdoId(m));
    p.setPolicyId(m.getPolicyId());
    p.setPrincipalName(m.getPrincipalName());
    p.setPrincipalType(m.getPrincipalType());
    p.setPrivilege(m.getPrivilege());
    p.setCreateTime(m.getCreateTime());
    p.setGrantor(m.getGrantor());
    p.setGrantorType(m.getGrantorType());
    p.setGrantOption(m.isGrantOption());
    return p;
  }

  @Override
  public void grantPolicyPriv(org.apache.hadoop.hive.metastore.api.PolicyPriv priv)
      throws InvalidObjectException, MetaException {
    boolean committed = false;
    Query existing = null;
    try {
      openTransaction();
      // Idempotent grant: if this (policy, principal, principalType, privilege) is
      // already granted, do nothing instead of inserting a duplicate row. Matches
      // built-in Hive's "no duplicate grants" rule (as a no-op rather than an
      // error), so re-running GRANT — e.g. re-running the coverage smoke — does not
      // accumulate duplicate POLICY_PRIVS rows.
      existing = pm.newQuery(MPolicyPriv.class,
          "policyId == pPid && principalName == pName && principalType == pType && privilege == pPriv");
      existing.declareParameters(
          "long pPid, java.lang.String pName, java.lang.String pType, java.lang.String pPriv");
      existing.setResult("count(this)");
      final long alreadyGranted = (Long) existing.executeWithArray(
          priv.getPolicyId(), priv.getPrincipalName(), priv.getPrincipalType(), priv.getPrivilege());
      if (alreadyGranted == 0) {
        MPolicyPriv m = new MPolicyPriv(priv.getPolicyId(), priv.getPrincipalName(),
            priv.getPrincipalType(), priv.getPrivilege(),
            priv.getCreateTime() == 0 ? System.currentTimeMillis() : priv.getCreateTime(),
            priv.getGrantor(), priv.getGrantorType(), priv.isGrantOption());
        pm.makePersistent(m);
      }
      committed = commitTransaction();
    } finally {
      if (existing != null) {
        existing.closeAll();
      }
      if (!committed) {
        rollbackTransaction();
      }
    }
  }

  @Override
  public void revokePolicyPriv(long policyPrivId) throws NoSuchObjectException, MetaException {
    boolean committed = false;
    try {
      openTransaction();
      MPolicyPriv m;
      try {
        m = pm.getObjectById(MPolicyPriv.class, policyPrivId);
      } catch (JDOObjectNotFoundException e) {
        throw new NoSuchObjectException("policy priv id=" + policyPrivId + " not found");
      }
      pm.deletePersistent(m);
      committed = commitTransaction();
    } finally {
      if (!committed) {
        rollbackTransaction();
      }
    }
  }

  @Override
  public List<org.apache.hadoop.hive.metastore.api.PolicyPriv> listPolicyPrivs(long policyId,
      String principalName) throws MetaException {
    boolean committed = false;
    Query query = null;
    List<org.apache.hadoop.hive.metastore.api.PolicyPriv> out = new ArrayList<>();
    try {
      openTransaction();
      StringBuilder filter = new StringBuilder();
      StringBuilder params = new StringBuilder();
      List<Object> args = new ArrayList<>();
      // A positive policyId matches that policy plus any policy_id == 0 org-wide
      // grants. policyId == 0 from the caller is the "all policies" wildcard
      // (SHOW ERASURE GRANT / SHOW ERASURE GRANT FOR <user>): drop the policyId
      // predicate entirely. The old else used "policyId == 0L", which matches
      // only the effectively-never-present org-wide rows, so every real grant was
      // hidden; a constant policyId comparison as the sole/AND-ed clause matched
      // nothing here regardless.
      if (policyId > 0) {
        filter.append("policyId == p1 || policyId == 0L");
        params.append("long p1");
        args.add(policyId);
      }
      if (principalName != null && !principalName.isEmpty()) {
        if (filter.length() > 0) {
          filter.insert(0, "(").append(") && ");
        }
        filter.append("principalName == pPrincipal");
        if (params.length() > 0) {
          params.append(", ");
        }
        params.append("java.lang.String pPrincipal");
        args.add(principalName);
      }
      List<MPolicyPriv> ms;
      if (filter.length() == 0) {
        // Full wildcard (no policy, no principal): every grant. A candidate-class
        // query with execute() — not executeWithArray on an empty array — is the
        // reliable "all instances" form.
        query = pm.newQuery(MPolicyPriv.class);
        query.setOrdering("createTime ascending");
        ms = (List<MPolicyPriv>) query.execute();
      } else {
        query = pm.newQuery(MPolicyPriv.class, filter.toString());
        query.declareParameters(params.toString());
        query.setOrdering("createTime ascending");
        ms = (List<MPolicyPriv>) query.executeWithArray(args.toArray());
      }
      for (MPolicyPriv m : ms) {
        out.add(convertToPolicyPriv(m));
      }
      committed = commitTransaction();
      return out;
    } finally {
      rollbackAndCleanup(committed, query);
    }
  }

  //endregion erasure policy governance
}
