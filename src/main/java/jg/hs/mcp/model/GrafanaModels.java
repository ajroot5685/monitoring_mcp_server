package jg.hs.mcp.model;

import java.util.List;

public final class GrafanaModels {

    private GrafanaModels() {
    }

    public record DatasourcesResult(
            int total,
            List<DatasourceSummary> datasources,
            String error
    ) {

    }

    public record DatasourceSummary(
            long id,
            String uid,
            String name,
            String type,
            String url,
            boolean isDefault
    ) {

    }

    public record DashboardSearchResult(
            String query,
            int total,
            List<DashboardSummary> dashboards,
            String error
    ) {

    }

    public record DashboardSummary(
            String uid,
            String title,
            String folderTitle,
            String url,
            List<String> tags
    ) {

    }

    public record DashboardQueriesResult(
            String uid,
            String title,
            List<String> tags,
            int panelCount,
            List<PanelQuery> panels,
            String error
    ) {

    }

    public record PanelQuery(
            String title,
            String type,
            String datasource,
            List<String> expressions
    ) {

    }

    public record AnnotationsResult(
            int total,
            List<AnnotationItem> annotations,
            String error
    ) {

    }

    public record AnnotationItem(
            long id,
            String time,
            String timeEnd,
            String text,
            List<String> tags,
            String dashboardUid
    ) {
        
    }
}
