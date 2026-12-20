package ai.prokrust.sdk;

import static ai.prokrust.api.v1alpha1.LicenseReportScope.*;
import static org.junit.jupiter.api.Assertions.*;

import ai.prokrust.api.v1alpha1.*;
import ai.prokrust.sdk.model.*;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.Callable;
import org.junit.jupiter.api.Test;

class ControlSurfaceTest extends LocalServer {
    private static final String ROOT = """
            {"kind":"TrainingRun","namespace":"analytics","name":"demo","uid":"uid"}
            """;
    private static final String FLOW = """
            {"kind":"Workflow","namespace":"analytics","name":"job","uid":"job-uid"}
            """;
    private static final String SCOPE = "\"resourceUid\":\"uid\",\"attemptUid\":\"attempt-2\"";
    private static final String SUMMARY = "{" + SCOPE
            + ",\"trainingRunUid\":\"uid\",\"stateToken\":\"state\",\"availability\":\"Live\",\"revision\":\"0\"}";
    private static final String FRAME = """
            {"scope":"LICENSE_REPORT_SCOPE_NAMESPACE","namespace":"analytics","snapshotId":"frame-1"}
            """;

    private JsonObject request(String method) {
        var last = requests.get(requests.size() - 1);
        assertEquals("/prokrust.api.v1alpha1." + method, last.path());
        assertEquals("Bearer ksa-" + requests.size(), last.headers().getFirst("Authorization"));
        assertEquals("1", last.headers().getFirst("Connect-Protocol-Version"));
        assertEquals("POST", last.method());
        return last.body();
    }

    private void resource(String method, String name, Callable<Resource> call) throws Exception {
        reply(SUCCESS.replace("demo", name));
        assertEquals("uid", call.call().getUid());
        var body = request(method);
        assertEquals("analytics", body.get("namespace").getAsString());
        assertEquals(name, body.get("name").getAsString());
        if (method.contains("/Create")) {
            assertEquals(specimen(method.split("/Create")[1] + "Spec"), body.get("spec"));
        } else {
            assertFalse(body.has("spec"));
        }
    }

    @Test void setupAndResourceRoutesSendFullSpecsAndExactNames() throws Exception {
        resource("CatalogService/CreateArtifactStore", "default",
                () -> client.createArtifactStore(ArtifactStoreSpec.from(example(ArtifactStoreSpec.class))));
        resource("CatalogService/GetArtifactStore", "default", client::getArtifactStore);
        resource("CatalogService/CreateBallistaCluster", "default",
                () -> client.createBallistaCluster(BallistaClusterSpec.from(example(BallistaClusterSpec.class))));
        resource("CatalogService/GetBallistaCluster", "default", client::getBallistaCluster);
        resource("CatalogService/CreateProkrustPolicy", "default",
                () -> client.createProkrustPolicy(ProkrustPolicySpec.from(example(ProkrustPolicySpec.class))));
        resource("CatalogService/GetProkrustPolicy", "default", client::getProkrustPolicy);
        resource("CatalogService/CreateGraphSnapshot", "demo",
                () -> client.createGraphSnapshot("demo", GraphSnapshotSpec.from(example(GraphSnapshotSpec.class))));
        resource("CatalogService/GetGraphSnapshot", "demo", () -> client.getGraphSnapshot("demo"));
        resource("CatalogService/CreateSnapshotBuild", "demo",
                () -> client.createSnapshotBuild("demo", SnapshotBuildSpec.from(example(SnapshotBuildSpec.class))));
        resource("CatalogService/GetSnapshotBuild", "demo", () -> client.getSnapshotBuild("demo"));
        resource("CatalogService/CreateTableSnapshot", "demo",
                () -> client.createTableSnapshot("demo", TableSnapshotSpec.from(example(TableSnapshotSpec.class))));
        resource("CatalogService/GetTableSnapshot", "demo", () -> client.getTableSnapshot("demo"));
        resource("TrainingService/CreateTrainingStudy", "demo",
                () -> client.createTrainingStudy("demo", TrainingStudySpec.from(example(TrainingStudySpec.class))));
        resource("TrainingService/GetTrainingStudy", "demo", () -> client.getTrainingStudy("demo"));
        resource("TrainingService/GetModel", "demo", () -> client.getModel("demo"));
        resource("PredictionService/CreateInferenceEndpoint", "demo",
                () -> client.createInferenceEndpoint("demo", InferenceEndpointSpec.from(example(InferenceEndpointSpec.class))));
        resource("PredictionService/GetInferenceEndpoint", "demo", () -> client.getInferenceEndpoint("demo"));
        assertEquals(17, requests.size());
    }

    @Test void ambiguousWriteIsSentOnceAndMismatchedReadsFail() throws Exception {
        replies.add(new Response(503, "{\"code\":\"unavailable\"}"));
        var study = TrainingStudySpec.from(example(TrainingStudySpec.class));
        assertThrows(RpcException.class, () -> client.createTrainingStudy("demo", study));
        assertEquals(1, requests.size());
        reply(SUCCESS);
        assertThrows(IOException.class, client::getArtifactStore);
        reply(SUCCESS.replace("analytics", "outside"));
        assertThrows(IOException.class, () -> client.getModel("demo"));
    }

    private void list(String method, ProkrustClient.ResourcePages pages) throws Exception {
        reply("{\"resources\":[" + SUCCESS + "],\"nextPageToken\":\"token+/=\"}");
        assertEquals("uid", pages.next().getResources(0).getUid());
        var first = request(method);
        assertEquals("analytics", first.get("namespace").getAsString());
        assertFalse(first.has("pageToken"));
        assertEquals(7, first.get("pageSize").getAsInt());
        assertTrue(pages.hasNext());
        reply("{}");
        pages.next();
        assertEquals("token+/=", request(method).get("pageToken").getAsString());
        assertFalse(pages.hasNext());
    }

    @Test void listsUseLazyPaginationAndRejectStaleIdentity() throws Exception {
        list("CatalogService/ListGraphSnapshots", client.listGraphSnapshots(7));
        list("CatalogService/ListSnapshotBuilds", client.listSnapshotBuilds(7));
        list("CatalogService/ListTableSnapshots", client.listTableSnapshots(7));
        list("CatalogService/ListGraphs", client.listGraphs(7));
        list("CatalogService/ListPredictionQueries", client.listPredictionQueries(7));
        list("CatalogService/ListSnapshotPreparations", client.listSnapshotPreparations(7));
        list("TrainingService/ListTrainingStudies", client.listTrainingStudies(7));
        list("TrainingService/ListModels", client.listModels(7));
        list("PredictionService/ListInferenceEndpoints", client.listInferenceEndpoints(7));
        reply("{\"resources\":[" + SUCCESS.replace("analytics", "outside") + "]}");
        assertThrows(IOException.class, client.listModels(0)::next);
        reply("{\"resources\":[" + run("", "Pending", 2) + "]}");
        assertThrows(IOException.class, client.listTrainingStudies(1)::next);
        assertThrows(IllegalArgumentException.class, () -> client.listInferenceEndpoints(501));
    }

    @Test void snapshotHistorySupportsCountsAndOrphansWithoutCursorLoops() throws Exception {
        reply("{\"totalCount\":20,\"runningCount\":5}");
        assertEquals(20, client.listSnapshotHistory("GraphSnapshot", "graph", false, 0, "").getTotalCount());
        var counts = request("CatalogService/ListSnapshotHistory");
        assertEquals("graph", counts.get("parentName").getAsString());
        assertEquals("GraphSnapshot", counts.get("snapshotKind").getAsString());
        assertFalse(counts.has("pageSize"));
        reply("{\"resources\":[" + SUCCESS + "]}");
        assertEquals(1, client.listSnapshotHistory("TableSnapshot", "", true, 100, "next").getResourcesCount());
        var orphans = request("CatalogService/ListSnapshotHistory");
        assertTrue(orphans.get("orphanedOnly").getAsBoolean());
        assertEquals("next", orphans.get("pageToken").getAsString());
        reply("{\"nextPageToken\":\"next\"}");
        assertThrows(IOException.class, () -> client.listSnapshotHistory("TableSnapshot", "", true, 5, "next"));
        assertThrows(IllegalArgumentException.class, () -> client.listSnapshotHistory("GraphSnapshot", "", false, 5, ""));
        assertThrows(IllegalArgumentException.class, () -> client.listSnapshotHistory("TableSnapshot", "t", true, 1, ""));
        assertThrows(IllegalArgumentException.class, () -> client.listSnapshotHistory("GraphSnapshot", "g", false, 101, ""));
        assertThrows(IllegalArgumentException.class, () -> client.listSnapshotHistory("Table", "t", false, 1, ""));
    }

    @Test void profilePreviewAndConversionReportsPinThePublishedSnapshot() throws Exception {
        var profile = "{\"snapshotRef\":" + ROOT.replace("TrainingRun", "TableSnapshot") + ",\"rowCount\":\"0\"}";
        reply(profile);
        var result = client.getTableSnapshotProfile(RUN);
        assertTrue(result.hasRowCount());
        assertFalse(result.hasNullCount());
        assertEquals("uid", request("CatalogService/GetTableSnapshotProfile").get("uid").getAsString());
        reply(profile.replace("demo", "replaced"));
        assertThrows(IOException.class, () -> client.getTableSnapshotProfile(RUN));
        reply("{\"manifestDigest\":\"sha\",\"file\":{\"index\":3}}");
        client.previewTableSnapshot(RUN, "sha", 3, -1L, 100);
        var preview = request("CatalogService/PreviewTableSnapshot");
        assertEquals("18446744073709551615", preview.get("rowOffset").getAsString());
        assertEquals("sha", preview.get("manifestDigest").getAsString());
        assertEquals(3, preview.get("fileIndex").getAsInt());
        reply("{\"manifestDigest\":\"other\",\"file\":{\"index\":3}}");
        assertThrows(IOException.class, () -> client.previewTableSnapshot(RUN, "sha", 3, 0, 1));
        var report = "{\"manifestDigest\":\"sha\",\"reportDigest\":\"content\",\"totalReports\":2}";
        reply(report);
        assertEquals("content", client.getTableSnapshotConversionReport(RUN, "sha", 1).getReportDigest());
        assertEquals(1, request("CatalogService/GetTableSnapshotConversionReport").get("reportIndex").getAsInt());
        reply(report.replace("sha", ""));
        client.getTableSnapshotConversionReport(RUN, "", 0);
        assertFalse(request("CatalogService/GetTableSnapshotConversionReport").has("manifestDigest"));
        reply(report);
        assertThrows(IOException.class, () -> client.getTableSnapshotConversionReport(RUN, "old", 0));
        reply(report);
        assertThrows(IOException.class, () -> client.getTableSnapshotConversionReport(RUN, "sha", 2));
    }

    @Test void modelReportChecksTheProducingRunSeparatelyFromTheModel() throws Exception {
        var model = projected("{\"trainingRunRef\":{\"uid\":\"producer\"}}");
        reply("{\"trainingRunUid\":\"producer\",\"reportJson\":\"{}\"}");
        assertEquals("{}", client.getModelReport(model).getReportJson());
        assertEquals("uid", request("TrainingService/GetModelReport").get("uid").getAsString());
        reply("{\"trainingRunUid\":\"uid\"}");
        assertThrows(IOException.class, () -> client.getModelReport(model));
        assertThrows(IllegalArgumentException.class, () -> client.getModelReport(RUN));
    }

    @Test void activityPagesKeepFiltersPartialViewsAndPinnedWorkflow() throws Exception {
        var root = client.activityReference("TrainingRun", RUN);
        var node = "{\"id\":\"run\",\"resourceRef\":" + ROOT + "}";
        reply("{\"roots\":[" + node + "],\"revision\":\"digest\"}");
        var page = client.listActivities(List.of("TrainingRun"), List.of("Running"), 10, "position");
        assertEquals(root, page.getRoots(0).getResourceRef());
        var filters = request("CatalogService/ListActivities");
        assertEquals("TrainingRun", filters.getAsJsonArray("kinds").get(0).getAsString());
        assertEquals("Running", filters.getAsJsonArray("states").get(0).getAsString());
        assertEquals("position", filters.get("pageToken").getAsString());
        reply("{\"nodes\":[" + node + ",{\"id\":\"planned\"}],\"incomplete\":true}");
        assertTrue(client.getActivity(root, 0, "").getIncomplete());
        assertEquals(JsonParser.parseString(ROOT), request("CatalogService/GetActivity").get("rootRef"));
        reply("{\"workflowRef\":" + FLOW + ",\"nextPageToken\":\"token\"}");
        var first = client.getActivityExecution(root, null, 1, "");
        var read = request("CatalogService/GetActivityExecution");
        assertEquals(JsonParser.parseString(ROOT), read.get("ownerRef"));
        assertFalse(read.has("workflowRef"));
        reply("{\"workflowRef\":" + FLOW + "}");
        client.getActivityExecution(root, first.getWorkflowRef(), 1, first.getNextPageToken());
        var next = request("CatalogService/GetActivityExecution");
        assertEquals(JsonParser.parseString(FLOW), next.get("workflowRef"));
        assertEquals("token", next.get("pageToken").getAsString());
        reply("{\"unavailableReason\":\"Forbidden\"}");
        assertFalse(client.getActivityExecution(root, null, 1, "").hasWorkflowRef());
        reply("{\"unavailableReason\":\"Forbidden\",\"nextPageToken\":\"token\"}");
        assertThrows(IOException.class, () -> client.getActivityExecution(root, null, 1, ""));
        reply("{\"nodes\":[" + node.replace("analytics", "outside") + "]}");
        assertThrows(IOException.class, () -> client.getActivity(root, 1, ""));
        reply("{\"nodes\":[" + node.replace(":\"uid\"", ":\"new\"") + "]}");
        assertThrows(IOException.class, () -> client.getActivity(root, 1, ""));
        reply("{\"workflowRef\":" + FLOW.replace("job-uid", "other") + "}");
        assertThrows(IOException.class, () -> client.getActivityExecution(root, first.getWorkflowRef(), 1, ""));
        var foreign = root.toBuilder().setNamespace("outside").build();
        assertThrows(IllegalArgumentException.class, () -> client.getActivity(foreign, 0, ""));
        assertThrows(IllegalArgumentException.class, () -> client.getActivity(root, 201, ""));
        assertThrows(IllegalArgumentException.class, () -> client.getActivityExecution(root, root, 0, ""));
    }

    @Test void summaryDiscoveryAndConditionalPollingPreserveZeroRevision() throws Exception {
        var latest = client.diagnosticScope("TrainingRun", RUN, "");
        reply(SUMMARY);
        var first = client.getTrainingDiagnosticsSummary(latest);
        var initial = request("TrainingService/GetTrainingDiagnosticsSummary");
        assertFalse(initial.getAsJsonObject("scope").has("attemptUid"));
        assertFalse(initial.has("ifRevision"));
        var scope = client.diagnosticScope("TrainingRun", RUN, first.getAttemptUid());
        var unchanged = SUMMARY.replace("\"Live\"", "\"Live\",\"notModified\":true");
        reply(unchanged);
        assertTrue(client.getTrainingDiagnosticsSummary(scope, first).getNotModified());
        var body = request("TrainingService/GetTrainingDiagnosticsSummary");
        assertEquals("0", body.get("ifRevision").getAsString());
        assertEquals("state", body.get("ifStateToken").getAsString());
        assertEquals("attempt-2", body.getAsJsonObject("scope").get("attemptUid").getAsString());
        reply(unchanged.replace("\"state\"", "\"other\""));
        assertThrows(IOException.class, () -> client.getTrainingDiagnosticsSummary(scope, first));
        reply(unchanged);
        assertThrows(IOException.class, () -> client.getTrainingDiagnosticsSummary(scope));
        var model = client.diagnosticScope("Model", RUN, "");
        reply(SUMMARY.replace("\"trainingRunUid\":\"uid\"", "\"trainingRunUid\":\"producer\""));
        var producer = client.getTrainingDiagnosticsSummary(model);
        assertEquals("producer", producer.getTrainingRunUid());
        var selected = client.diagnosticScope("Model", RUN, producer.getAttemptUid());
        reply(SUMMARY);
        assertThrows(IOException.class, () -> client.getTrainingDiagnosticsSummary(selected, producer));
        reply(SUMMARY.replace("attempt-2", "other"));
        assertThrows(IOException.class, () -> client.getTrainingDiagnosticsSummary(scope));
        assertThrows(IllegalArgumentException.class, () -> client.getTrainingDiagnosticsSummary(latest, first));
        assertThrows(IllegalArgumentException.class, () -> client.getTrainingDiagnosticEvents(latest, 10, ""));
        assertThrows(IllegalArgumentException.class, () -> client.diagnosticScope("TrainingStudy", RUN, ""));
    }

    @Test void metricEventsAndExportCarryOpaqueCursorsAndExposeResyncWithoutReplay() throws Exception {
        var scope = client.diagnosticScope("TrainingRun", RUN, "attempt-2");
        var metric = GetTrainingMetricSeriesRequest.newBuilder().setScope(scope).addMetricKeys("loss")
                .setAxis("step").setFrom(0).setTo(-1L).setMaxPoints(100).setCursor("metric+/=").build();
        reply("{" + SCOPE + ",\"downsampled\":true,\"cursor\":\"next\"}");
        assertTrue(client.getTrainingMetricSeries(metric).getDownsampled());
        var series = request("TrainingService/GetTrainingMetricSeries");
        assertEquals("metric+/=", series.get("cursor").getAsString());
        assertEquals("0", series.get("from").getAsString());
        assertEquals("18446744073709551615", series.get("to").getAsString());
        assertEquals("attempt-2", series.getAsJsonObject("scope").get("attemptUid").getAsString());
        reply("{" + SCOPE + ",\"cursor\":\"events\",\"events\":[{\"epoch\":0}]}");
        assertTrue(client.getTrainingDiagnosticEvents(scope, 15, "events").getEvents(0).hasEpoch());
        var events = request("TrainingService/GetTrainingDiagnosticEvents");
        assertEquals("events", events.get("cursor").getAsString());
        assertEquals(15, events.get("limit").getAsInt());
        reply("{" + SCOPE + ",\"jsonl\":\"{}\\n\",\"cursor\":\"more\",\"hasMore\":true}");
        var data = client.exportTrainingDiagnostics(scope, "jsonl");
        assertEquals("{}\n", data.getJsonl());
        assertTrue(data.getHasMore());
        assertEquals("jsonl", request("TrainingService/ExportTrainingDiagnostics").get("cursor").getAsString());
        var resync = "{" + SCOPE + ",\"resync\":true}";
        reply(resync);
        reply(resync);
        reply(resync);
        assertTrue(client.getTrainingMetricSeries(metric).getResync());
        assertTrue(client.getTrainingDiagnosticEvents(scope, 15, "events").getResync());
        assertTrue(client.exportTrainingDiagnostics(scope, data.getCursor()).getResync());
        assertEquals(6, requests.size());
        reply("{" + SCOPE + ",\"cursor\":\"same\",\"hasMore\":true}");
        assertThrows(IOException.class, () -> client.getTrainingDiagnosticEvents(scope, 0, "same"));
        reply("{" + SCOPE + ",\"hasMore\":true}");
        assertThrows(IOException.class, () -> client.exportTrainingDiagnostics(scope, "same"));
        reply(resync.replace("attempt-2", "other"));
        assertThrows(IOException.class, () -> client.getTrainingMetricSeries(metric));
        reply(resync.replace("\"uid\"", "\"other\""));
        assertThrows(IOException.class, () -> client.exportTrainingDiagnostics(scope, ""));
        assertThrows(IllegalArgumentException.class, () -> client.getTrainingDiagnosticEvents(scope, 201, ""));
        assertThrows(IllegalArgumentException.class, () -> client.getTrainingMetricSeries(
                metric.toBuilder().setFrom(-1L).setTo(0).build()));
        assertThrows(IllegalArgumentException.class, () -> client.getTrainingMetricSeries(
                metric.toBuilder().setMaxPoints(3).build()));
    }

    @Test void licenseReadsRequireExplicitScopeAndOneSnapshot() throws Exception {
        var workspace = LICENSE_REPORT_SCOPE_NAMESPACE;
        var installation = LICENSE_REPORT_SCOPE_INSTALLATION;
        assertThrows(IllegalArgumentException.class, () -> client.getLicenseStatus(LICENSE_REPORT_SCOPE_UNSPECIFIED));
        assertThrows(IllegalArgumentException.class, () -> client.getLicenseActivation(workspace));
        assertThrows(IllegalArgumentException.class, () -> client.listLicenseWorkloads(workspace, 501, "", ""));
        assertTrue(requests.isEmpty());
        reply("{\"status\":" + FRAME + "}");
        var status = client.getLicenseStatus(workspace).getStatus();
        assertEquals("analytics", request("LicensingService/GetLicenseStatus").get("namespace").getAsString());
        var page = FRAME.replace("\"frame-1\"", "\"frame-1\",\"workloads\":[" + ROOT + "]");
        reply(page);
        var workloads = client.listLicenseWorkloads(workspace, 1, "opaque", status.getSnapshotId());
        assertEquals("demo", workloads.getWorkloads(0).getName());
        var body = request("LicensingService/ListLicenseWorkloads");
        assertEquals("frame-1", body.get("expectedSnapshotId").getAsString());
        assertEquals("opaque", body.get("pageToken").getAsString());
        assertEquals("analytics", body.get("namespace").getAsString());
        reply(page.replace("frame-1", "frame-2"));
        assertThrows(IOException.class, () -> client.listLicenseWorkloads(workspace, 1, "opaque", "frame-1"));
        reply(page.replace(ROOT, ROOT.replace("analytics", "outside")));
        assertThrows(IOException.class, () -> client.listLicenseWorkloads(workspace, 1, "opaque", "frame-1"));
        reply("{\"status\":" + FRAME + "}");
        assertThrows(IOException.class, () -> client.getLicenseStatus(installation));
        var global = "{\"scope\":\"LICENSE_REPORT_SCOPE_INSTALLATION\",\"snapshotId\":\"frame-2\"}";
        reply("{\"status\":" + global + "}");
        client.getLicenseStatus(installation);
        var report = request("LicensingService/GetLicenseStatus");
        assertEquals(installation.name(), report.get("scope").getAsString());
        assertFalse(report.has("namespace"));
        reply(global);
        client.listLicenseWorkloads(installation, 0, "", "frame-2");
        assertFalse(request("LicensingService/ListLicenseWorkloads").has("namespace"));
        reply("{\"uid\":\"activation\",\"resourceVersion\":\"version/1\",\"ready\":true}");
        assertTrue(client.getLicenseActivation(installation).getReady());
        assertTrue(request("LicensingService/GetLicenseActivation").isEmpty());
        reply("{}");
        assertThrows(IOException.class, () -> client.getLicenseActivation(installation));
    }
}
