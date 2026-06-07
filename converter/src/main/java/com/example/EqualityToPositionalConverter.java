package com.example;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Types;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

public class EqualityToPositionalConverter {

    private static final Logger log = LoggerFactory.getLogger(EqualityToPositionalConverter.class);

    public static void main(String[] args) throws Exception {
        System.setProperty(
            "software.amazon.awssdk.http.service.impl",
            "software.amazon.awssdk.http.urlconnection.UrlConnectionSdkHttpService"
        );

        RESTCatalog catalog = initCatalog();

        try {
            String tableNamespace = env("TABLE_NAMESPACE", "demo");
            String tableName      = env("TABLE_NAME",      "employees");
            String realtimeBranch = env("REALTIME_BRANCH", "realtime");
            TableIdentifier tableId = TableIdentifier.of(tableNamespace, tableName);
            Table table = catalog.loadTable(tableId);
            log.info("Loaded table: {}", table.name());

            Snapshot realtimeSnapshot = resolveRealtimeBranchSnapshot(table, realtimeBranch);
            log.info("Realtime branch tip snapshot: {}", realtimeSnapshot.snapshotId());

            // Determine the watermark: the last realtime snapshot already converted.
            // Each converter commit tags main's snapshot with "converter.realtime-watermark".
            // On first run there is no tag yet, so we seed from main's current snapshot —
            // the branch point where realtime diverged. Walking past it would re-add data
            // files already on main and duplicate rows.
            Snapshot mainSnapshot = table.currentSnapshot();
            Long watermarkSnapshotId = null;
            if (mainSnapshot != null) {
                String watermarkStr = mainSnapshot.summary().get("converter.realtime-watermark");
                if (watermarkStr != null) {
                    watermarkSnapshotId = Long.parseLong(watermarkStr);
                    log.info("Watermark (last processed realtime snapshot): {}", watermarkSnapshotId);
                } else {
                    watermarkSnapshotId = mainSnapshot.snapshotId();
                    log.info("First run — seeding watermark from main snapshot: {}", watermarkSnapshotId);
                }
            }

            if (watermarkSnapshotId != null && realtimeSnapshot.snapshotId() == watermarkSnapshotId) {
                log.info("Realtime branch has not advanced since last run — nothing to do.");
                return;
            }

            List<Snapshot> newSnapshots = collectNewSnapshots(table, realtimeSnapshot, watermarkSnapshotId);
            log.info("New realtime snapshots to process: {}", newSnapshots.size());

            List<DeleteFile> equalityDeleteFiles = collectAddedEqualityDeleteFiles(newSnapshots, table.io());
            log.info("Equality delete files found: {}", equalityDeleteFiles.size());

            List<DataFile> newDataFiles = new ArrayList<>();
            for (Snapshot snap : newSnapshots) {
                for (DataFile df : snap.addedDataFiles(table.io())) newDataFiles.add(df);
            }
            log.info("New data files to carry to main: {}", newDataFiles.size());

            if (equalityDeleteFiles.isEmpty()) {
                log.info("No new equality deletes — nothing to commit.");
                return;
            }

            Schema idSchema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

            Set<Long> deletedIds = readDeletedIds(equalityDeleteFiles, table.io(), idSchema);
            log.info("Unique IDs to delete: {}", deletedIds);

            // Scan main branch data files — not realtime's. Flink's new data files land on
            // realtime at the same sequence number as the equality deletes, making them immune
            // to those deletes by spec. Main only has the pre-upsert rows we want to retire.
            Map<String, List<Long>> positions = resolvePositions(
                mainSnapshot, deletedIds, table.io(), table.specs()
            );
            int totalPositions = positions.values().stream().mapToInt(List::size).sum();
            log.info("Resolved {} row position(s) across {} data file(s)", totalPositions, positions.size());

            if (totalPositions == 0 && newDataFiles.isEmpty()) {
                log.info("No matching rows and no new data files — nothing to commit.");
                return;
            }

            DeleteFile posDeleteFile = null;
            if (totalPositions > 0) {
                posDeleteFile = writePositionalDeleteFile(table, positions);
                log.info("Wrote positional delete file: {}", posDeleteFile.path());
            }

            commitToMain(table, posDeleteFile, newDataFiles, realtimeSnapshot.snapshotId());
            log.info("Done — {} new data file(s){}, watermark -> {}",
                newDataFiles.size(),
                posDeleteFile != null ? " + positional deletes" : "",
                realtimeSnapshot.snapshotId());

        } finally {
            catalog.close();
        }
    }

    static RESTCatalog initCatalog() {
        String catalogUri  = env("CATALOG_URI",          "http://localhost:8181/api/catalog");
        String warehouse   = env("CATALOG_WAREHOUSE",    "quickstart_catalog");
        String credential  = env("CATALOG_CREDENTIAL",   "root:s3cr3t");
        String scope       = env("CATALOG_SCOPE",        "PRINCIPAL_ROLE:ALL");
        String s3Endpoint  = env("S3_ENDPOINT",          "");
        String s3AccessKey = env("AWS_ACCESS_KEY_ID",     "polaris_root");
        String s3SecretKey = env("AWS_SECRET_ACCESS_KEY", "polaris_pass");
        String s3Region    = env("S3_REGION",            "us-west-2");

        log.info("Connecting to catalog at: {}", catalogUri);

        Map<String, String> props = new HashMap<>();
        props.put("uri",                  catalogUri);
        props.put("oauth2-server-uri",    catalogUri + "/v1/oauth/tokens");
        props.put("warehouse",            warehouse);
        props.put("credential",           credential);
        props.put("scope",                scope);
        props.put("io-impl",              "org.apache.iceberg.aws.s3.S3FileIO");
        props.put("s3.access-key-id",     s3AccessKey);
        props.put("s3.secret-access-key", s3SecretKey);
        props.put("s3.region",            s3Region);
        // Only configure a custom S3 endpoint in local/MinIO mode; omit for native AWS S3
        if (!s3Endpoint.isEmpty()) {
            props.put("s3.endpoint",          s3Endpoint);
            props.put("s3.path-style-access", "true");
        }

        RESTCatalog catalog = new RESTCatalog();
        catalog.initialize("converter", props);
        log.info("Connected to catalog");
        return catalog;
    }

    private static String env(String key, String defaultValue) {
        String value = System.getenv(key);
        return (value != null && !value.isEmpty()) ? value : defaultValue;
    }

    static Snapshot resolveRealtimeBranchSnapshot(Table table, String branchName) {
        SnapshotRef ref = table.refs().get(branchName);
        if (ref == null) {
            throw new IllegalStateException(
                "Branch '" + branchName + "' does not exist on table " + table.name());
        }
        Snapshot snapshot = table.snapshot(ref.snapshotId());
        if (snapshot == null) {
            throw new IllegalStateException(
                "Snapshot " + ref.snapshotId() + " for branch '" + branchName + "' not found");
        }
        return snapshot;
    }

    // Walk the snapshot chain from tip back to (but not including) watermarkSnapshotId,
    // returning snapshots in chronological (oldest-first) order.
    static List<Snapshot> collectNewSnapshots(Table table, Snapshot tip, Long watermarkSnapshotId) {
        Deque<Snapshot> result = new ArrayDeque<>();
        Snapshot current = tip;
        while (current != null) {
            if (watermarkSnapshotId != null && current.snapshotId() == watermarkSnapshotId) break;
            result.addFirst(current);
            Long parentId = current.parentId();
            current = (parentId != null) ? table.snapshot(parentId) : null;
        }
        return new ArrayList<>(result);
    }

    // Only files ADDED by each snapshot, not the cumulative branch state.
    static List<DeleteFile> collectAddedEqualityDeleteFiles(List<Snapshot> snapshots, FileIO io) throws IOException {
        List<DeleteFile> result = new ArrayList<>();
        for (Snapshot snapshot : snapshots) {
            for (DeleteFile df : snapshot.addedDeleteFiles(io)) {
                if (df.content() == FileContent.EQUALITY_DELETES) result.add(df.copy());
            }
        }
        return result;
    }

    static Set<Long> readDeletedIds(List<DeleteFile> deleteFiles, FileIO io, Schema deleteSchema) throws IOException {
        Set<Long> deletedIds = new HashSet<>();
        for (DeleteFile deleteFile : deleteFiles) {
            InputFile inputFile = io.newInputFile(deleteFile.path().toString());
            try (CloseableIterable<Record> records =
                     Parquet.read(inputFile)
                            .project(deleteSchema)
                            .createReaderFunc(fileSchema ->
                                GenericParquetReaders.buildReader(deleteSchema, fileSchema))
                            .build()) {
                for (Record record : records) {
                    Object idValue = record.getField("id");
                    if (idValue != null) deletedIds.add((Long) idValue);
                }
            }
        }
        return deletedIds;
    }

    static Map<String, List<Long>> resolvePositions(
            Snapshot snapshot,
            Set<Long> deletedIds,
            FileIO io,
            Map<Integer, PartitionSpec> specs) throws IOException {

        Map<String, List<Long>> filePathToPositions = new HashMap<>();
        Schema idOnlySchema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

        for (ManifestFile manifest : snapshot.dataManifests(io)) {
            try (ManifestReader<DataFile> reader = ManifestFiles.read(manifest, io, specs)) {
                for (DataFile dataFile : reader) {
                    String filePath = dataFile.path().toString();
                    InputFile inputFile = io.newInputFile(filePath);
                    try (CloseableIterable<Record> records =
                             Parquet.read(inputFile)
                                    .project(idOnlySchema)
                                    .createReaderFunc(fileSchema ->
                                        GenericParquetReaders.buildReader(idOnlySchema, fileSchema))
                                    .build()) {
                        long position = 0;
                        for (Record record : records) {
                            Object idValue = record.getField("id");
                            if (idValue != null && deletedIds.contains((Long) idValue)) {
                                filePathToPositions
                                    .computeIfAbsent(filePath, k -> new ArrayList<>())
                                    .add(position);
                            }
                            position++;
                        }
                    }
                }
            }
        }
        return filePathToPositions;
    }

    static DeleteFile writePositionalDeleteFile(Table table, Map<String, List<Long>> positions) throws IOException {
        String outputPath = table.location() + "/data/pos-deletes-" + UUID.randomUUID() + ".parquet";
        OutputFile outputFile = table.io().newOutputFile(outputPath);

        PositionDeleteWriter<Void> writer = Parquet.writeDeletes(outputFile)
            .withSpec(table.spec())
            .buildPositionWriter();

        try (PositionDeleteWriter<Void> w = writer) {
            PositionDelete<Void> positionDelete = PositionDelete.create();
            for (Map.Entry<String, List<Long>> entry : positions.entrySet()) {
                for (Long pos : entry.getValue()) {
                    w.write(positionDelete.set(entry.getKey(), pos, null));
                }
            }
        }
        return (DeleteFile) writer.toDeleteFile();
    }

    // Commits new data files and a positional delete file to main, tagging the snapshot
    // with the realtime snapshot ID as a watermark for the next converter run.
    static void commitToMain(Table table, DeleteFile posDeleteFile, List<DataFile> newDataFiles, long realtimeSnapshotId) {
        RowDelta rowDelta = table.newRowDelta().toBranch("main");
        for (DataFile df : newDataFiles) rowDelta.addRows(df);
        if (posDeleteFile != null) rowDelta.addDeletes(posDeleteFile);
        rowDelta.set("converter.realtime-watermark", String.valueOf(realtimeSnapshotId));
        rowDelta.commit();
    }
}
