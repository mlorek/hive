import java.nio.file.Files;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

/**
 * Minimal terminal-free batch SQL runner over Hive JDBC, for benchmark scripts.
 * beeline needs a pty on JDK 21, and feeding a multi-megabyte statement through a pty
 * stalls; this reads a file, runs each ';'-terminated statement, and prints result rows
 * tab-separated. A failed statement prints "Error: ..." and the run continues.
 *
 *   java -cp hive-jdbc-*-standalone.jar JdbcRun.java jdbc:hive2://host:port/default user file.sql
 */
public class JdbcRun {
  public static void main(String[] args) throws Exception {
    final List<String> lines = Files.readAllLines(Paths.get(args[2]));
    try (Connection c = DriverManager.getConnection(args[0], args[1], "");
         Statement st = c.createStatement()) {
      final StringBuilder sb = new StringBuilder();
      for (final String raw : lines) {
        final String line = raw.strip();
        if (line.isEmpty() || line.startsWith("--")) {
          continue;
        }
        sb.append(line).append('\n');
        if (!line.endsWith(";")) {
          continue;
        }
        final String sql = sb.substring(0, sb.lastIndexOf(";"));
        sb.setLength(0);
        try {
          if (st.execute(sql)) {
            try (ResultSet rs = st.getResultSet()) {
              final int n = rs.getMetaData().getColumnCount();
              while (rs.next()) {
                final StringBuilder row = new StringBuilder();
                for (int i = 1; i <= n; i++) {
                  row.append(i > 1 ? "\t" : "").append(rs.getString(i));
                }
                System.out.println(row);
              }
            }
          }
        } catch (SQLException e) {
          System.out.println("Error: " + String.valueOf(e.getMessage()).replace('\n', ' '));
        }
      }
    }
  }
}
