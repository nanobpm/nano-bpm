/*
 * Validates BPMN files against the BPMN 2.0 XML schema exactly as a Camunda 8
 * broker does on deployment (https://github.com/nanobpm/nano-bpm/issues/4815):
 * `Bpmn.readModelFromStream` of the pinned zeebe-bpmn-model parses the file and
 * validates it against the XSDs bundled in that jar. Element order is part of
 * that schema, and nano's own parser does not check it.
 *
 * Run through formal/parity/schema/check-schema.mjs, which resolves the pinned
 * jars and picks the files.
 *
 * Input (stdin): one path per line. Output (stdout): one line per INVALID file,
 * `<path>\t<message>`. Exits 0 when it could check every file; the caller
 * decides what an invalid file means.
 */

import io.camunda.zeebe.model.bpmn.Bpmn;
import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

public final class ValidateBpmn {
  public static void main(String[] args) throws Exception {
    PrintStream out = new PrintStream(System.out, true, StandardCharsets.UTF_8);
    BufferedReader in =
        new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
    for (String path; (path = in.readLine()) != null; ) {
      try (InputStream bpmn = Files.newInputStream(Path.of(path))) {
        Bpmn.readModelFromStream(bpmn);
      } catch (RuntimeException e) {
        // The wrapper only says "SAXException while parsing input stream"; the
        // element and line number are in the root cause.
        Throwable root = e;
        while (root.getCause() != null) root = root.getCause();
        out.println(path + "\t" + String.valueOf(root.getMessage()).replaceAll("\\s+", " "));
      }
    }
  }
}
