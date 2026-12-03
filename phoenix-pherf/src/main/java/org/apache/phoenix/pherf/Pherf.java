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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.phoenix.pherf;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.phoenix.pherf.PherfConstants.CompareType;
import org.apache.phoenix.pherf.PherfConstants.GeneratePhoenixStats;
import org.apache.phoenix.pherf.analysis.Analysis;
import org.apache.phoenix.pherf.configuration.DataModel;
import org.apache.phoenix.pherf.configuration.RunOverrides;
import org.apache.phoenix.pherf.configuration.Scenario;
import org.apache.phoenix.pherf.configuration.XMLConfigParser;
import org.apache.phoenix.pherf.exception.AnalysisException;
import org.apache.phoenix.pherf.exception.ValidationException;
import org.apache.phoenix.pherf.jmx.MonitorManager;
import org.apache.phoenix.pherf.latency.LatencyRecorders;
import org.apache.phoenix.pherf.result.ResultUtil;
import org.apache.phoenix.pherf.schema.SchemaReader;
import org.apache.phoenix.pherf.spi.ConnectionCache;
import org.apache.phoenix.pherf.util.GoogleChartGenerator;
import org.apache.phoenix.pherf.util.PhoenixUtil;
import org.apache.phoenix.pherf.util.ResourceList;
import org.apache.phoenix.pherf.validation.ScenarioValidator;
import org.apache.phoenix.pherf.validation.ValidationReport;
import org.apache.phoenix.pherf.validation.ValidationReport.Finding;
import org.apache.phoenix.pherf.verdict.HealthVerdict;
import org.apache.phoenix.pherf.verdict.VerdictSettings;
import org.apache.phoenix.pherf.workload.QueryExecutor;
import org.apache.phoenix.pherf.workload.Workload;
import org.apache.phoenix.pherf.workload.WorkloadExecutor;
import org.apache.phoenix.pherf.workload.WriteWorkload;
import org.apache.phoenix.pherf.workload.mt.MultiTenantWorkload;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.phoenix.thirdparty.com.google.common.annotations.VisibleForTesting;
import org.apache.phoenix.thirdparty.com.google.common.collect.Lists;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.CommandLine;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.CommandLineParser;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.DefaultParser;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.HelpFormatter;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.Option;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.Options;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.ParseException;

public class Pherf {
  private static final Logger LOGGER = LoggerFactory.getLogger(Pherf.class);
  private static final Options options = new Options();
  private final PhoenixUtil phoenixUtil = PhoenixUtil.create();

  static {
    options.addOption("disableSchemaApply", "disableSchemaApply", false,
      "Set to disable schema from being applied.");
    options.addOption("disableRuntimeResult", "disableRuntimeResult", false,
      "Set to disable writing detailed CSV file during query execution. Those will eventually get written at the end of query execution.");
    options.addOption("z", "zookeeper", true,
      "HBase Zookeeper address for connection. Default: localhost");
    options.addOption("q", "query", false, "Executes multi-threaded query sets");
    options.addOption("listFiles", "listFiles", false, "List available resource files");
    options.addOption("mt", "multi-tenant", false,
      "Multi tenanted workloads based on load profiles.");
    options.addOption("l", "load", false,
      "Pre-loads data according to specified configuration values.");
    options.addOption("scenarioFile", "scenarioFile", true,
      "Regex or file name for the Test Scenario configuration .xml file to use.");
    options.addOption("scenarioName", "scenarioName", true,
      "Regex or scenario name from the Test Scenario configuration .xml file to use.");
    options.addOption("drop", "drop", true, "Regex drop all tables with schema name as PHERF. "
      + "\nExample drop Event tables: -drop .*(EVENT).* Drop all: -drop .* or -drop all");
    options.addOption("schemaFile", "schemaFile", true,
      "Regex or file name for the Test phoenix table schema .sql to use.");
    options.addOption("m", "monitor", false, "Launch the stats profilers");
    options.addOption("monitorFrequency", "monitorFrequency", true,
      "Override for frequency in Ms for which monitor should log stats. "
        + "\n See pherf.default.monitorFrequency in pherf.properties");
    options.addOption("rowCountOverride", "rowCountOverride", true,
      "Row count override to use instead of one specified in scenario.");
    options.addOption("hint", "hint", true,
      "Executes all queries with specified hint. Example SMALL");
    options.addOption("log_per_nrows", "log_per_nrows", true,
      "Default value to display log line after every 'N' row load");
    options.addOption("diff", "diff", false,
      "Run pherf in verification mode and diff with exported results");
    options.addOption("export", "export", false,
      "Exports query results to CSV files in " + PherfConstants.EXPORT_DIR + " directory");
    options.addOption("writerThreadSize", "writerThreadSize", true,
      "Override the default number of writer threads. "
        + "See pherf.default.dataloader.threadpool in Pherf.properties.");
    options.addOption("h", "help", false, "Get help on using this utility.");
    options.addOption("d", "debug", false, "Put tool in debug mode");
    options.addOption("stats", "stats", false,
      "Update Phoenix Statistics after data is loaded with -l argument");
    options.addOption("label", "label", true,
      "Label a run. Result file name will be suffixed with specified label");
    options.addOption("compare", "compare", true, "Specify labeled run(s) to compare");
    options.addOption("useAverageCompareType", "useAverageCompareType", false,
      "Compare results with Average query time instead of default is Minimum query time.");
    options.addOption("t", "thin", false, "Use the Phoenix Thin Driver");
    options.addOption("s", "server", true, "The URL for the Phoenix QueryServer");
    options.addOption("b", "batchApi", false, "Use JDBC Batch API for writes");
    options.addOption("connectionCache", "connectionCache", false,
      "Reuse connections through a cache of at most pherf.default.threadpool idle connections");
    options.addOption("runDurationMs", "runDurationMs", true,
      "Override the run duration of every query set, in ms: the open loop stages keep their shape."
        + " Needs -q.");
    options.addOption("threadCount", "threadCount", true,
      "Override the concurrency of every query set. Needs -q.");
    options.addOption("targetRate", "targetRate", true,
      "Override the peak rate of every open loop query set, in operations per second: the other"
        + " rates scale with it. Needs -q.");
    options.addOption("validate", "validate", false,
      "Validate the -scenarioFile files and their DDL offline, with no database connection: print"
        + " each finding, write VALIDATION_<label>.json to the results directory, and exit with "
        + ScenarioValidator.EXIT_CODE + " when a rule fails. Uses -label, -schemaFile,"
        + " -disableSchemaApply and -rowCountOverride.");
    options.addOption("allowUnknownTags", "allowUnknownTags", false,
      "Let the scenario validation pass XML elements and attributes that this Pherf does not know,"
        + " as in a scenario for a newer Pherf. Each one goes to the log. Every other rule still"
        + " fails.");
    options.addOption(Option.builder("analyze").longOpt("analyze").hasArgs().argName("DIR")
      .desc("Analyze replicate run bundles offline, with no database connection: one DIR of"
        + " replicates, or a baseline DIR and a candidate DIR. Each subdirectory of a DIR is one"
        + " replicate: a harness run bundle or a Pherf results_HDR directory. Writes"
        + " ANALYSIS_<label>.json to the results directory and exits with 0, 1 for unusable"
        + " input, " + Analysis.EXIT_CLASS_MISMATCH + " when the run classes differ (no report),"
        + " or " + Analysis.EXIT_FAIL + " when a check fails. Uses -label. See ANALYSIS.md.")
      .build());
  }

  private final String zookeeper;
  private final String scenarioFile;
  private final String scenarioName;
  private final String schemaFile;
  private final String queryHint;
  private final Properties globalProperties;
  private final boolean preLoadData;
  private final boolean multiTenantWorkload;
  private final String dropPherfTablesRegEx;
  private final boolean executeQuerySets;
  private final boolean isFunctional;
  private final boolean monitor;
  private final int rowCountOverride;
  private final boolean listFiles;
  private final boolean applySchema;
  private final boolean writeRuntimeResults;
  private final GeneratePhoenixStats generateStatistics;
  private final String label;
  private final String compareResults;
  private final CompareType compareType;
  private final boolean thinDriver;
  private final String queryServerUrl;
  private final boolean connectionCache;
  private final RunOverrides overrides;
  private final boolean validate;
  private final boolean allowUnknownTags;
  private final String[] analyze;
  private final VerdictSettings verdictSettings;
  private Properties properties = new Properties();

  @VisibleForTesting
  WorkloadExecutor workloadExecutor;

  public Pherf(String[] args, Properties connProperties) throws Exception {
    this(args);
    // merging global and connection properties into properties.
    if (connProperties != null) this.properties.putAll(connProperties);
  }

  public Pherf(String[] args) throws Exception {
    CommandLineParser parser = DefaultParser.builder().setAllowPartialMatching(false)
      .setStripLeadingAndTrailingQuotes(false).build();
    CommandLine command = null;
    HelpFormatter hf = new HelpFormatter();

    try {
      command = parser.parse(options, args);
    } catch (ParseException e) {
      hf.printHelp("Pherf", options);
      LOGGER.error("Something went wrong while parsing.", e);
      System.exit(1);
    }

    globalProperties =
      PherfConstants.create().getProperties(PherfConstants.PHERF_PROPERTIES, false);
    dropPherfTablesRegEx = command.getOptionValue("drop");
    monitor = command.hasOption("m");
    String monitorFrequency = (command.hasOption("m") && command.hasOption("monitorFrequency"))
      ? command.getOptionValue("monitorFrequency")
      : globalProperties.getProperty("pherf.default.monitorFrequency");
    globalProperties.setProperty("pherf.default.monitorFrequency", monitorFrequency);
    LOGGER.debug("Using Monitor: " + monitor);
    LOGGER.debug("Monitor Frequency Ms:" + monitorFrequency);
    globalProperties.setProperty(PherfConstants.LOG_PER_NROWS_NAME, getLogPerNRow(command));

    preLoadData = command.hasOption("l");
    multiTenantWorkload = command.hasOption("mt");
    executeQuerySets = command.hasOption("q");
    zookeeper = command.getOptionValue("z", "localhost");
    queryHint = command.getOptionValue("hint");
    isFunctional = command.hasOption("diff");
    listFiles = command.hasOption("listFiles");
    applySchema = !command.hasOption("disableSchemaApply");
    writeRuntimeResults = !command.hasOption("disableRuntimeResult");
    scenarioFile =
      command.hasOption("scenarioFile") ? command.getOptionValue("scenarioFile") : null;
    scenarioName =
      command.hasOption("scenarioName") ? command.getOptionValue("scenarioName") : null;
    schemaFile = command.hasOption("schemaFile") ? command.getOptionValue("schemaFile") : null;
    rowCountOverride = Integer.parseInt(command.getOptionValue("rowCountOverride", "0"));
    generateStatistics =
      command.hasOption("stats") ? GeneratePhoenixStats.YES : GeneratePhoenixStats.NO;
    String writerThreadPoolSize = command.getOptionValue("writerThreadSize",
      globalProperties.getProperty("pherf.default.dataloader.threadpool"));
    globalProperties.setProperty("pherf.default.dataloader.threadpool", writerThreadPoolSize);
    label = command.getOptionValue("label");
    compareResults = command.getOptionValue("compare");
    compareType =
      command.hasOption("useAverageCompareType") ? CompareType.AVERAGE : CompareType.MINIMUM;
    thinDriver = command.hasOption("thin");
    if (thinDriver) {
      queryServerUrl = command.getOptionValue("server", "http://localhost:8765");
    } else {
      queryServerUrl = null;
    }

    connectionCache = command.hasOption("connectionCache");
    validate = command.hasOption("validate");
    allowUnknownTags = command.hasOption("allowUnknownTags");
    analyze = command.getOptionValues("analyze");

    if (command.hasOption('b')) {
      // If the '-b' option was provided, set the system property for WriteWorkload to pick up.
      System.setProperty(WriteWorkload.USE_BATCH_API_PROPERTY, Boolean.TRUE.toString());
    }

    if (
      (command.hasOption("h") || (args == null || args.length == 0))
        && !command.hasOption("listFiles")
    ) {
      hf.printHelp("Pherf", options);
      System.exit(1);
    }
    overrides = RunOverrides.of(command.getOptionValue("runDurationMs"),
      command.getOptionValue("threadCount"), command.getOptionValue("targetRate"),
      executeQuerySets);
    PhoenixUtil.setRowCountOverride(rowCountOverride);
    if (!thinDriver) {
      LOGGER.info("Using thick driver with ZooKeepers '{}'", zookeeper);
      PhoenixUtil.setZookeeper(zookeeper);
    } else {
      LOGGER.info("Using thin driver with PQS '{}'", queryServerUrl);
      // Enables the thin-driver and sets the PQS URL
      PhoenixUtil.useThinDriver(queryServerUrl);
    }
    ResultUtil.setFileSuffix(label);
    this.properties.putAll(globalProperties);
    // Validate pherf.verdict.* properties eagerly so an invalid value aborts the run before any
    // database connection is opened.
    verdictSettings = VerdictSettings.of(properties);
  }

  private String getLogPerNRow(CommandLine command) {
    try {
      String logPerNRows = (command.hasOption("log_per_nrows"))
        ? command.getOptionValue("log_per_nrows")
        : globalProperties.getProperty(PherfConstants.LOG_PER_NROWS_NAME,
          String.valueOf(PherfConstants.LOG_PER_NROWS));
      if (Integer.valueOf(logPerNRows) > 0) {
        return logPerNRows;
      }
    } catch (Exception e) {
      LOGGER.warn("Invalid Log per N rows value. Phoenix will pick the default value.");
    }

    return String.valueOf(PherfConstants.LOG_PER_NROWS);
  }

  public Properties getProperties() {
    return this.properties;
  }

  public static void main(String[] args) {
    try {
      new Pherf(args).run();
    } catch (ValidationException e) {
      LOGGER.error(e.getMessage());
      System.exit(ScenarioValidator.EXIT_CODE);
    } catch (AnalysisException e) {
      LOGGER.error(e.getMessage());
      System.exit(e.getExitCode());
    } catch (Exception e) {
      e.printStackTrace();
      LOGGER.error("Something went wrong.", e);
      System.exit(1);
    }
  }

  /**
   * Validates the configured scenario files and the DDL statements for the run without opening a
   * database connection. A standard run invokes this check before executing any phase that can
   * establish a connection. When -allowUnknownTags is specified, unrecognized XML elements and
   * attributes are logged rather than reported as errors. Under -validate, the validation rules
   * evaluate both the models as written and the models after applying launch overrides, and the
   * report is written to the results directory and printed to stdout. A standard run validates the
   * models as written, applies launch overrides after the pre-run gate, and writes the report only
   * when a validation rule fails.
   * @param schema the schema reader for the run, or null when the run applies no schema
   * @return the parsed data model for each scenario file, to be reused by the runtime parser
   * @throws ValidationException when any validation rule fails
   */
  private Map<Path, DataModel> validateScenarios(SchemaReader schema) throws Exception {
    Map<Path, DataModel> models = new LinkedHashMap<>();
    ValidationReport report =
      ScenarioValidator.validate(scenarioFile, schema, models, validate ? overrides : null);
    if (allowUnknownTags) {
      for (Finding finding : report.waiveUnknownNames()) {
        LOGGER.warn("-allowUnknownTags lets this pass: " + finding);
      }
    }
    if (validate || report.getErrors() > 0) {
      ResultUtil util = new ResultUtil();
      util.ensureBaseResultDirExists();
      File dir = new File(PherfConstants.create().getProperty("pherf.default.results.dir"));
      Path json = report.write(dir, util.getSuffix().substring(1));
      report.print(System.out, json);
      if (report.getErrors() > 0) {
        throw new ValidationException(
          "Validation failed with " + report.getErrors() + " error(s); see " + json);
      }
    }
    LOGGER.info("The scenario files pass the validation: " + report.getFiles());
    return models;
  }

  public void run() throws Exception {
    MonitorManager monitorManager = null;
    List<Workload> workloads = new ArrayList<>();
    workloadExecutor = new WorkloadExecutor(properties, workloads, !isFunctional);
    HealthVerdict verdict = null;
    boolean completed = false;
    try {
      if (listFiles) {
        ResourceList list = new ResourceList(PherfConstants.RESOURCE_DATAMODEL);
        Collection<Path> schemaFiles =
          list.getResourceList(PherfConstants.SCHEMA_ROOT_PATTERN + ".sql");
        System.out.println("Schema Files:");
        for (Path path : schemaFiles) {
          System.out.println(path);
        }
        list = new ResourceList(PherfConstants.RESOURCE_SCENARIO);
        Collection<Path> scenarioFiles =
          list.getResourceList(PherfConstants.SCENARIO_ROOT_PATTERN + ".xml");
        System.out.println("Scenario Files:");
        for (Path path : scenarioFiles) {
          System.out.println(path);
        }
        return;
      }

      // Offline analysis reads completed runs without opening a database connection.
      if (analyze != null) {
        ResultUtil util = new ResultUtil();
        util.ensureBaseResultDirExists();
        File dir = new File(PherfConstants.create().getProperty("pherf.default.results.dir"));
        Analysis.run(analyze, dir, util.getSuffix().substring(1), System.out);
        return;
      }

      // Compare results and exit
      if (null != compareResults) {
        LOGGER.info("\nStarting to compare results and exiting for " + compareResults);
        new GoogleChartGenerator(compareResults, compareType).readAndRender();
        return;
      }

      // Execute scenario validation as a pre-run gate before any phase that can open a database
      // connection; when -validate is specified, exit immediately after validation completes.
      if (validate && scenarioFile == null) {
        throw new IllegalArgumentException("-validate needs -scenarioFile");
      }
      SchemaReader schema = applySchema
        ? new SchemaReader(phoenixUtil, schemaFile == null ? ".*.sql" : schemaFile)
        : null;
      Map<Path, DataModel> models = scenarioFile == null ? null : validateScenarios(schema);
      if (validate) {
        return;
      }
      XMLConfigParser parser = null;
      if (models != null) {
        parser = new XMLConfigParser(scenarioFile, models);
        // Apply launch overrides to the parsed query sets before data load; the query executor
        // validates the effective query set configurations.
        overrides.apply(parser.getDataModels());
      }

      // Drop tables with PHERF schema and regex comparison
      if (null != dropPherfTablesRegEx) {
        LOGGER.info("\nDropping existing table with PHERF namename and " + dropPherfTablesRegEx
          + " regex expression.");
        phoenixUtil.deleteTables(dropPherfTablesRegEx);
      }

      if (schema != null) {
        LOGGER.info("\nStarting to apply schema...");
        schema.applySchema();
      }

      // If no scenario file specified then we are done.
      if (parser == null) {
        return;
      }

      LatencyRecorders.begin(properties);
      verdict = HealthVerdict.begin(verdictSettings);
      if (connectionCache) {
        // The closed-loop workload executes at most this many concurrent operations at a time.
        ConnectionCache.begin(workloadExecutor.getPoolSize());
      }
      if (monitor) {
        monitorManager = new MonitorManager(
          Integer.parseInt(globalProperties.getProperty("pherf.default.monitorFrequency")));
        workloadExecutor.add(monitorManager);
      }

      // Bound the verdict read-sampling window to the measured workload so that it captures a -mt
      // workload while excluding a -l data load.
      if (multiTenantWorkload) {
        verdict.startReads();
      }
      // Schema and Data Load
      if (preLoadData || multiTenantWorkload) {
        LOGGER.info("\nStarting Data Load...");
        List<Workload> newWorkloads = Lists.newArrayList();
        try {
          if (multiTenantWorkload) {
            for (DataModel model : parser.getDataModels()) {
              for (Scenario scenario : model.getScenarios()) {
                if ((scenarioName != null) && (scenarioName.compareTo(scenario.getName()) != 0)) {
                  continue;
                }
                Workload workload =
                  new MultiTenantWorkload(phoenixUtil, model, scenario, properties);
                newWorkloads.add(workload);
              }
            }
          } else {
            newWorkloads.add(new WriteWorkload(parser, properties, generateStatistics));
          }

          if (newWorkloads.isEmpty()) {
            throw new IllegalArgumentException("Found no new workload");
          }

          for (Workload workload : newWorkloads) {
            workloadExecutor.add(workload);
          }

          // Wait for dataLoad to complete
          workloadExecutor.get();
        } finally {
          if (!newWorkloads.isEmpty()) {
            for (Workload workload : newWorkloads) {
              workload.complete();
            }
          }
        }
      } else {
        LOGGER.info("\nSKIPPED: Data Load and schema creation as -l argument not specified");
      }
      if (!multiTenantWorkload) {
        verdict.startReads();
      }

      // Execute multi-threaded query sets
      if (executeQuerySets) {
        LOGGER.info("\nStarting to apply Execute Queries...");

        workloadExecutor.add(new QueryExecutor(parser, phoenixUtil, workloadExecutor,
          parser.getDataModels(), queryHint, isFunctional, writeRuntimeResults));

      } else {
        LOGGER.info("\nSKIPPED: Multithreaded query set execution as -q argument not specified");
      }

      // Clean up the monitor explicitly
      if (monitorManager != null) {
        LOGGER.info("Run completed. Shutting down Monitor.");
        monitorManager.complete();
      }

      // Collect any final jobs
      workloadExecutor.get();
      completed = true;
    } finally {
      if (workloadExecutor != null) {
        LOGGER.info("Run completed. Shutting down thread pool.");
        workloadExecutor.shutdown();
      }
      // Close all remaining idle connections, logging any close errors without rethrowing them.
      ConnectionCache.finish();
      try {
        LatencyRecorders.Recording recording = LatencyRecorders.finish();
        // HealthVerdict logs any write failure internally so that verdict generation never alters
        // the outcome of the run.
        if (verdict != null && recording != null) {
          verdict.finish(recording, workloadExecutor);
        }
      } catch (IOException e) {
        if (completed) {
          throw e;
        }
        // The run failed before this error occurred, so log this failure without rethrowing it to
        // ensure that the caller receives the original exception.
        LOGGER.error("Cannot write the latency report", e);
      }
    }
  }
}
