/*
 * Part of the nano Zeebe differential-trace harness (formal/traces, #1391).
 */
package io.nanobpm.traces;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.Test;

/**
 * Unit tests of {@link Layout#addDi}: the harvest's DI emitter must turn a model without (or with
 * partial) DI into one {@link Scenarios#requireDi} accepts, without touching the model itself.
 */
public class LayoutTest {

  private static final Path DIR = Path.of("scenario-x");

  private static final String PROCESS =
      """
        <bpmn:process id="p" isExecutable="true">
          <bpmn:startEvent id="start" />
          <bpmn:exclusiveGateway id="split" />
          <bpmn:serviceTask id="a" />
          <bpmn:subProcess id="sub">
            <bpmn:startEvent id="subStart" />
            <bpmn:userTask id="inner" />
            <bpmn:endEvent id="subEnd" />
            <bpmn:sequenceFlow id="s1" sourceRef="subStart" targetRef="inner" />
            <bpmn:sequenceFlow id="s2" sourceRef="inner" targetRef="subEnd" />
          </bpmn:subProcess>
          <bpmn:boundaryEvent id="timer" attachedToRef="a">
            <bpmn:timerEventDefinition><bpmn:timeDuration>PT1M</bpmn:timeDuration></bpmn:timerEventDefinition>
          </bpmn:boundaryEvent>
          <bpmn:endEvent id="end" />
          <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="split" />
          <bpmn:sequenceFlow id="f2" sourceRef="split" targetRef="a" />
          <bpmn:sequenceFlow id="f3" sourceRef="split" targetRef="sub" />
          <bpmn:sequenceFlow id="f4" sourceRef="a" targetRef="end" />
          <bpmn:sequenceFlow id="f5" sourceRef="sub" targetRef="end" />
          <bpmn:sequenceFlow id="f6" sourceRef="timer" targetRef="end" />
          <bpmn:sequenceFlow id="loop" sourceRef="a" targetRef="split" />
        </bpmn:process>
      """;

  private static String model(final String diagram) {
    return """
        <?xml version="1.0" encoding="UTF-8"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" id="d">
        """
        + PROCESS
        + diagram
        + "</bpmn:definitions>\n";
  }

  @Test
  public void addsCompleteDiToAModelWithoutAny() throws IOException {
    final String xml = model("");
    assertThrows(IllegalArgumentException.class, () -> Scenarios.requireDi(xml, DIR));
    final String laid = Layout.addDi(xml);
    Scenarios.requireDi(laid, DIR);
    // The model is kept verbatim: only the diagram is inserted.
    assertTrue(laid.contains(PROCESS));
    assertTrue(laid.contains("bpmnElement=\"sub\" isExpanded=\"true\""));
  }

  @Test
  public void replacesPartialDi() throws IOException {
    final String partial =
        """
          <bpmndi:BPMNDiagram xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" id="old">
            <bpmndi:BPMNPlane id="oldPlane" bpmnElement="p">
              <bpmndi:BPMNShape id="start_old" bpmnElement="start" />
            </bpmndi:BPMNPlane>
          </bpmndi:BPMNDiagram>
        """;
    final String xml = model(partial);
    assertThrows(IllegalArgumentException.class, () -> Scenarios.requireDi(xml, DIR));
    final String laid = Layout.addDi(xml);
    Scenarios.requireDi(laid, DIR);
    assertFalse("the partial diagram is dropped", laid.contains("start_old"));
    assertEquals(1, count(laid, "<bpmndi:BPMNDiagram"));
  }

  @Test
  public void childrenSitInsideTheirExpandedSubProcess() throws IOException {
    final String laid = Layout.addDi(model(""));
    final int[] sub = bounds(laid, "sub");
    for (final String child : new String[] {"subStart", "inner", "subEnd"}) {
      final int[] c = bounds(laid, child);
      assertTrue(child + " inside sub", c[0] >= sub[0] && c[1] >= sub[1]);
      assertTrue(child + " inside sub", c[0] + c[2] <= sub[0] + sub[2]);
      assertTrue(child + " inside sub", c[1] + c[3] <= sub[1] + sub[3]);
    }
    // Boundary event straddles its host's bottom edge.
    final int[] a = bounds(laid, "a");
    final int[] timer = bounds(laid, "timer");
    assertTrue(timer[1] < a[1] + a[3] && timer[1] + timer[3] > a[1] + a[3]);
  }

  @Test
  public void keepsDiagramTextInsideCdataAndComments() throws IOException {
    final String doc =
        "<bpmn:documentation><![CDATA[<bpmndi:BPMNDiagram id=\"example\"/>]]></bpmn:documentation>";
    final String comment = "<!-- <bpmndi:BPMNDiagram id=\"c\"></bpmndi:BPMNDiagram> -->";
    final String xml =
        model("").replace("<bpmn:serviceTask id=\"a\" />", "<bpmn:serviceTask id=\"a\">" + doc + "</bpmn:serviceTask>")
            .replace("</bpmn:definitions>", comment + "\n</bpmn:definitions>");
    final String laid = Layout.addDi(Layout.addDi(xml));
    Scenarios.requireDi(laid, DIR);
    assertTrue("CDATA content kept", laid.contains(doc));
    assertTrue("comment content kept", laid.contains(comment));
    assertEquals(1, count(laid, "id=\"nano_harvest_diagram\""));
  }

  @Test
  public void emitsADiagramPerProcessWithoutACollaboration() throws IOException {
    final String second =
        """
          <bpmn:process id="q" isExecutable="true">
            <bpmn:startEvent id="qStart" />
            <bpmn:endEvent id="qEnd" />
            <bpmn:sequenceFlow id="qf" sourceRef="qStart" targetRef="qEnd" />
          </bpmn:process>
        """;
    // Partial DI: only the first process has a diagram (the fuzz-2330261 shape).
    final String partial =
        """
          <bpmndi:BPMNDiagram xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" id="old">
            <bpmndi:BPMNPlane id="oldPlane" bpmnElement="p" />
          </bpmndi:BPMNDiagram>
        """;
    final String laid = Layout.addDi(model(second + partial));
    Scenarios.requireDi(laid, DIR);
    assertEquals(2, count(laid, "<bpmndi:BPMNDiagram"));
    final int qPlane = laid.indexOf("bpmnElement=\"q\">");
    final int pPlane = laid.indexOf("bpmnElement=\"p\">");
    assertTrue("a plane per process", pPlane >= 0 && qPlane > pPlane);
    // Each process's shapes and flows sit in its own plane.
    assertTrue(laid.indexOf("bpmnElement=\"start\"") < qPlane);
    assertTrue(laid.indexOf("bpmnElement=\"f1\"") < qPlane);
    assertTrue(laid.indexOf("bpmnElement=\"qStart\"") > qPlane);
    assertTrue(laid.indexOf("bpmnElement=\"qf\"") > qPlane);
  }

  @Test
  public void drawsPoolsAndMessageFlowsOfACollaboration() throws IOException {
    final String collab =
        """
          <bpmn:collaboration id="c">
            <bpmn:participant id="poolP" processRef="p" />
            <bpmn:participant id="blackBox" />
            <bpmn:messageFlow id="m1" sourceRef="a" targetRef="blackBox" />
            <bpmn:messageFlow id="m2" sourceRef="blackBox" targetRef="start" />
          </bpmn:collaboration>
        """;
    final String xml =
        model("").replace("<bpmn:process id=\"p\"", collab + "<bpmn:process id=\"p\"");
    // Pools and message flows are DI coverage too: shapes/edges only for the process are partial.
    final String processOnly =
        Layout.addDi(model("")).replace("<bpmn:process id=\"p\"", collab + "<bpmn:process id=\"p\"");
    assertThrows(IllegalArgumentException.class, () -> Scenarios.requireDi(processOnly, DIR));
    final String laid = Layout.addDi(xml);
    Scenarios.requireDi(laid, DIR);
    assertEquals(1, count(laid, "<bpmndi:BPMNDiagram"));
    assertTrue(laid.contains("bpmnElement=\"c\">"));
    final int[] pool = bounds(laid, "poolP");
    for (final String id : new String[] {"start", "a", "sub", "end"}) {
      final int[] b = bounds(laid, id);
      assertTrue(id + " inside its pool", b[0] >= pool[0] && b[1] >= pool[1]);
      assertTrue(id + " inside its pool", b[0] + b[2] <= pool[0] + pool[2]);
      assertTrue(id + " inside its pool", b[1] + b[3] <= pool[1] + pool[3]);
    }
    final int[] box = bounds(laid, "blackBox");
    assertTrue("black-box pool below", box[1] >= pool[1] + pool[3]);
  }

  @Test
  public void generatedDiIdsNeverCollideWithModelIds() throws IOException {
    // Distinct nodes `start` and `start_di`: a naive `<id>_di` scheme gives two DI elements the
    // id `start_di` (one of them also colliding with the model node itself).
    final String xml =
        model("")
            .replace(
                "<bpmn:startEvent id=\"start\" />",
                "<bpmn:startEvent id=\"start\" /><bpmn:endEvent id=\"start_di\" />"
                    + "<bpmn:endEvent id=\"nano_harvest_plane\" />");
    final String laid = Layout.addDi(xml);
    Scenarios.requireDi(laid, DIR);
    final Matcher m = Pattern.compile("\\sid=\"([^\"]*)\"").matcher(laid);
    final java.util.Set<String> seen = new java.util.HashSet<>();
    while (m.find()) {
      assertTrue("duplicate id " + m.group(1), seen.add(m.group(1)));
    }
  }

  @Test
  public void drawsAnUnpooledProcessInItsOwnDiagram() throws IOException {
    // A collaboration plus an independent (unpooled) process, e.g. a call-activity callee.
    final String collab =
        """
          <bpmn:collaboration id="c">
            <bpmn:participant id="poolP" processRef="p" />
          </bpmn:collaboration>
        """;
    final String callee =
        """
          <bpmn:process id="q" isExecutable="true">
            <bpmn:startEvent id="qStart" />
            <bpmn:endEvent id="qEnd" />
            <bpmn:sequenceFlow id="qf" sourceRef="qStart" targetRef="qEnd" />
          </bpmn:process>
        """;
    final String xml =
        model(callee).replace("<bpmn:process id=\"p\"", collab + "<bpmn:process id=\"p\"");
    final String laid = Layout.addDi(xml);
    Scenarios.requireDi(laid, DIR);
    assertEquals(2, count(laid, "<bpmndi:BPMNDiagram"));
    final int cPlane = laid.indexOf("bpmnElement=\"c\">");
    final int qPlane = laid.indexOf("bpmnElement=\"q\">");
    assertTrue("a plane for the collaboration and for q", cPlane >= 0 && qPlane > cPlane);
    assertTrue(laid.indexOf("bpmnElement=\"start\"") < qPlane);
    assertTrue(laid.indexOf("bpmnElement=\"qStart\"") > qPlane);
    assertTrue(laid.indexOf("bpmnElement=\"qf\"") > qPlane);
    // The callee's plane starts at the origin, not below the collaboration's pools.
    assertTrue(bounds(laid, "qStart")[1] < bounds(laid, "end")[1] + 200);
  }

  @Test
  public void keepsTrailingCommentsAndProcessingInstructions() throws IOException {
    final String tail = "<!-- generated model --><?nano keep?>\n";
    final String xml = model("") + tail;
    final String laid = Layout.addDi(xml);
    Scenarios.requireDi(laid, DIR);
    assertTrue(laid.endsWith("</bpmn:definitions>\n" + tail));
    // A closing tag inside a trailing comment is text, not the root's end.
    final String fake = model("") + "<!-- </bpmn:definitions> -->\n";
    final String laidFake = Layout.addDi(fake);
    assertTrue(laidFake.endsWith("</bpmn:definitions>\n<!-- </bpmn:definitions> -->\n"));
    // Nor is one inside a trailing processing instruction.
    final String pi = model("") + "<?nano </bpmn:definitions>?>\n";
    final String laidPi = Layout.addDi(pi);
    assertTrue(laidPi.endsWith("</bpmn:definitions>\n<?nano </bpmn:definitions>?>\n"));
    assertTrue(laidPi.indexOf("<bpmndi:BPMNDiagram") < laidPi.indexOf("<?nano"));
  }

  @Test
  public void emitsADiagramPerCollaboration() throws IOException {
    final String collabs =
        """
          <bpmn:collaboration id="c">
            <bpmn:participant id="poolP" processRef="p" />
          </bpmn:collaboration>
          <bpmn:collaboration id="c2">
            <bpmn:participant id="poolQ" processRef="q" />
          </bpmn:collaboration>
        """;
    final String other =
        """
          <bpmn:process id="q" isExecutable="true">
            <bpmn:startEvent id="qStart" />
            <bpmn:endEvent id="qEnd" />
            <bpmn:sequenceFlow id="qf" sourceRef="qStart" targetRef="qEnd" />
          </bpmn:process>
        """;
    final String xml =
        model(other).replace("<bpmn:process id=\"p\"", collabs + "<bpmn:process id=\"p\"");
    final String laid = Layout.addDi(xml);
    Scenarios.requireDi(laid, DIR);
    assertEquals(2, count(laid, "<bpmndi:BPMNDiagram"));
    final int c = laid.indexOf("bpmnElement=\"c\">");
    final int c2 = laid.indexOf("bpmnElement=\"c2\">");
    assertTrue("a plane per collaboration", c >= 0 && c2 > c);
    assertTrue(laid.indexOf("bpmnElement=\"poolP\"") < c2);
    assertTrue(laid.indexOf("bpmnElement=\"start\"") < c2);
    assertTrue(laid.indexOf("bpmnElement=\"poolQ\"") > c2);
    assertTrue(laid.indexOf("bpmnElement=\"qStart\"") > c2);
    // The second collaboration's plane starts at its own origin.
    assertTrue(bounds(laid, "qStart")[1] < bounds(laid, "end")[1] + 200);
  }

  @Test
  public void drawsASharedProcessInEveryCollaborationThatReferencesIt() throws IOException {
    final String collabs =
        """
          <bpmn:collaboration id="c">
            <bpmn:participant id="poolA" processRef="p" />
          </bpmn:collaboration>
          <bpmn:collaboration id="c2">
            <bpmn:participant id="poolB" processRef="p" />
          </bpmn:collaboration>
        """;
    final String xml =
        model("").replace("<bpmn:process id=\"p\"", collabs + "<bpmn:process id=\"p\"");
    final String laid = Layout.addDi(xml);
    Scenarios.requireDi(laid, DIR);
    assertEquals(2, count(laid, "<bpmndi:BPMNDiagram"));
    final String second = laid.substring(laid.indexOf("bpmnElement=\"c2\">"));
    assertTrue("process shapes in the second plane", second.contains("bpmnElement=\"start\""));
    assertTrue("flow edges in the second plane", second.contains("bpmnElement=\"f1\""));
    assertEquals(2, count(laid, "bpmnElement=\"start\""));
    assertEquals(2, count(laid, "bpmnElement=\"f1\""));
    // poolB wraps the process, not a black-box pool below it.
    assertEquals(bounds(laid, "poolA")[1], bounds(second, "poolB")[1]);
  }

  @Test
  public void replacesPartialDiWithClosingTagTextInsideOpaqueContent() throws IOException {
    for (final String opaque :
        new String[] {
          "<!-- example </bpmndi:BPMNDiagram> -->",
          "<![CDATA[ </bpmndi:BPMNDiagram> ]]>",
          "<?nano </bpmndi:BPMNDiagram> ?>"
        }) {
      final String partial =
          "  <bpmndi:BPMNDiagram xmlns:bpmndi=\"http://www.omg.org/spec/BPMN/20100524/DI\""
              + " id=\"old\">\n"
              + "    "
              + opaque
              + "\n    <bpmndi:BPMNPlane id=\"oldPlane\" bpmnElement=\"p\">\n"
              + "      <bpmndi:BPMNShape id=\"start_old\" bpmnElement=\"start\" />\n"
              + "    </bpmndi:BPMNPlane>\n  </bpmndi:BPMNDiagram>\n";
      final String laid = Layout.addDi(model(partial));
      Scenarios.requireDi(laid, DIR);
      assertFalse(opaque, laid.contains("start_old"));
      assertFalse(opaque, laid.contains(opaque));
      assertEquals(opaque, 1, count(laid, "<bpmndi:BPMNDiagram"));
    }
  }

  @Test
  public void ignoresLookAlikeTagsInCommentsCdataAndProcessingInstructions() throws IOException {
    final String[] wrappers = {
      "<!-- %s -->", "<![CDATA[%s]]>", "<?nano %s?>",
    };
    final String[] lookAlikes = {
      "</bpmn:definitions>",
      "<bpmndi:BPMNDiagram id=\"fake\"><bpmndi:BPMNPlane bpmnElement=\"p\"/></bpmndi:BPMNDiagram>",
    };
    for (final String w : wrappers) {
      for (final String look : lookAlikes) {
        final String opaque = String.format(w, look);
        // CDATA is only legal inside an element; comments and PIs also go before and after the root.
        final String inside =
            model("").replace("<bpmn:endEvent id=\"end\" />",
                "<bpmn:endEvent id=\"end\"><bpmn:documentation>" + opaque
                    + "</bpmn:documentation></bpmn:endEvent>");
        assertKept(inside, opaque);
        if (!w.startsWith("<![CDATA[")) {
          final String before =
              model("").replace("<bpmn:definitions ", opaque + "\n<bpmn:definitions ");
          assertKept(before, opaque);
          final String after = model("") + opaque + "\n";
          assertKept(after, opaque);
          assertTrue(Layout.addDi(after).endsWith("</bpmn:definitions>\n" + opaque + "\n"));
        }
      }
    }
  }

  private static void assertKept(final String xml, final String opaque) throws IOException {
    final String laid = Layout.addDi(Layout.addDi(xml));
    Scenarios.requireDi(laid, DIR);
    assertTrue("opaque text kept: " + opaque, laid.contains(opaque));
    assertEquals(1, count(laid, "id=\"nano_harvest_diagram\""));
    final int root = laid.lastIndexOf("</bpmn:definitions>\n");
    assertTrue("diagram inside the root", laid.indexOf("id=\"nano_harvest_diagram\"") < root);
  }

  private static final String Q =
      """
        <bpmn:process id="q" isExecutable="true">
          <bpmn:startEvent id="qStart" />
          <bpmn:endEvent id="qEnd" />
          <bpmn:sequenceFlow id="qf" sourceRef="qStart" targetRef="qEnd" />
        </bpmn:process>
      """;

  @Test
  public void emitsADiagramPerCollaborationWithItsBlackBoxPools() throws IOException {
    final String collabs =
        """
          <bpmn:collaboration id="c1">
            <bpmn:participant id="poolP" processRef="p" />
            <bpmn:participant id="bb1" />
            <bpmn:messageFlow id="m1" sourceRef="a" targetRef="bb1" />
          </bpmn:collaboration>
          <bpmn:collaboration id="c2">
            <bpmn:participant id="poolQ" processRef="q" />
            <bpmn:participant id="bb2" />
            <bpmn:messageFlow id="m2" sourceRef="bb2" targetRef="qStart" />
          </bpmn:collaboration>
        """;
    final String laid =
        Layout.addDi(model(Q).replace("<bpmn:process id=\"p\"", collabs + "<bpmn:process id=\"p\""));
    Scenarios.requireDi(laid, DIR);
    assertEquals(2, count(laid, "<bpmndi:BPMNDiagram"));
    final int c1 = laid.indexOf("bpmnElement=\"c1\">");
    final int c2 = laid.indexOf("bpmnElement=\"c2\">");
    assertTrue("a plane per collaboration", c1 >= 0 && c2 > c1);
    for (final String id : new String[] {"poolP", "bb1", "m1", "start", "f1"}) {
      final int at = laid.indexOf("bpmnElement=\"" + id + "\"");
      assertTrue(id + " in c1's plane", at > c1 && at < c2);
    }
    for (final String id : new String[] {"poolQ", "bb2", "m2", "qStart", "qf"}) {
      assertTrue(id + " in c2's plane", laid.indexOf("bpmnElement=\"" + id + "\"") > c2);
    }
    assertFalse("no plane for a process drawn in a pool", laid.contains("bpmnElement=\"q\">"));
    final int[] poolQ = bounds(laid, "poolQ");
    final int[] qStart = bounds(laid, "qStart");
    assertTrue(qStart[1] >= poolQ[1] && qStart[1] + qStart[3] <= poolQ[1] + poolQ[3]);
    assertTrue("black box below its pool", bounds(laid, "bb2")[1] >= poolQ[1] + poolQ[3]);
  }

  @Test
  public void drawsAProcessSharedByTwoCollaborationsInFullInEach() throws IOException {
    final String collabs =
        """
          <bpmn:collaboration id="c1">
            <bpmn:participant id="poolP1" processRef="p" />
            <bpmn:participant id="bb1" />
            <bpmn:messageFlow id="m1" sourceRef="bb1" targetRef="a" />
          </bpmn:collaboration>
          <bpmn:collaboration id="c2">
            <bpmn:participant id="poolP2" processRef="p" />
            <bpmn:participant id="bb2" />
            <bpmn:messageFlow id="m2" sourceRef="bb2" targetRef="a" />
          </bpmn:collaboration>
        """;
    final String laid =
        Layout.addDi(model("").replace("<bpmn:process id=\"p\"", collabs + "<bpmn:process id=\"p\""));
    Scenarios.requireDi(laid, DIR);
    assertEquals(2, count(laid, "<bpmndi:BPMNDiagram"));
    assertFalse("no standalone plane for a pooled process", laid.contains("bpmnElement=\"p\">"));
    final int c2 = laid.indexOf("bpmnElement=\"c2\">");
    assertTrue(c2 > 0);
    final String first = laid.substring(0, c2);
    final String second = laid.substring(c2);
    for (final String id : new String[] {"start", "a", "inner", "timer", "f1", "s1", "loop"}) {
      assertEquals(id + " drawn once in c1", 1, count(first, "bpmnElement=\"" + id + "\""));
      assertEquals(id + " drawn once in c2", 1, count(second, "bpmnElement=\"" + id + "\""));
    }
    final Matcher ids = Pattern.compile(" id=\"([^\"]+)\"").matcher(laid);
    final Set<String> seen = new HashSet<>();
    while (ids.find()) {
      assertTrue("duplicate id " + ids.group(1), seen.add(ids.group(1)));
    }
  }

  @Test
  public void generatedDiIdsNeverCollideWithModelIdsInSharedPlanes() throws IOException {
    final String collabs =
        """
          <bpmn:collaboration id="c1">
            <bpmn:participant id="poolP1" processRef="p" />
          </bpmn:collaboration>
          <bpmn:collaboration id="c2">
            <bpmn:participant id="poolP2" processRef="p" />
          </bpmn:collaboration>
        """;
    final String laid =
        Layout.addDi(
            model("")
                .replace("<bpmn:process id=\"p\"", collabs + "<bpmn:process id=\"p\"")
                .replace("\"inner\"", "\"start_di_2\"")
                .replace("\"loop\"", "\"a_di\"")
                .replace("\"f1\"", "\"nano_harvest_plane_2\""));
    Scenarios.requireDi(laid, DIR);
    final Matcher ids = Pattern.compile(" id=\"([^\"]+)\"").matcher(laid);
    final Set<String> seen = new HashSet<>();
    while (ids.find()) {
      assertTrue("duplicate id " + ids.group(1), seen.add(ids.group(1)));
    }
  }

  @Test
  public void givesAProcessOutsideTheCollaborationItsOwnDiagram() throws IOException {
    final String collab =
        """
          <bpmn:collaboration id="c">
            <bpmn:participant id="poolP" processRef="p" />
          </bpmn:collaboration>
        """;
    final String laid =
        Layout.addDi(model(Q).replace("<bpmn:process id=\"p\"", collab + "<bpmn:process id=\"p\""));
    Scenarios.requireDi(laid, DIR);
    assertEquals(2, count(laid, "<bpmndi:BPMNDiagram"));
    final int c = laid.indexOf("bpmnElement=\"c\">");
    final int q = laid.indexOf("bpmnElement=\"q\">");
    assertTrue(c >= 0 && q > c);
    assertTrue(laid.indexOf("bpmnElement=\"start\"") < q);
    assertTrue(laid.indexOf("bpmnElement=\"qStart\"") > q);
    assertTrue(laid.indexOf("bpmnElement=\"qf\"") > q);
  }

  @Test
  public void refusesAModelWithoutAProcess() {
    assertThrows(
        IOException.class,
        () ->
            Layout.addDi(
                "<bpmn:definitions xmlns:bpmn=\"http://www.omg.org/spec/BPMN/20100524/MODEL\" />"));
  }

  private static int count(final String s, final String needle) {
    int n = 0;
    for (int i = s.indexOf(needle); i >= 0; i = s.indexOf(needle, i + 1)) {
      n++;
    }
    return n;
  }

  private static int[] bounds(final String xml, final String id) {
    final Matcher m =
        Pattern.compile(
                "bpmnElement=\""
                    + id
                    + "\"[^>]*>\\s*<dc:Bounds x=\"(-?\\d+)\" y=\"(-?\\d+)\" width=\"(\\d+)\""
                    + " height=\"(\\d+)\"")
            .matcher(xml);
    assertTrue("shape for " + id, m.find());
    return new int[] {
      Integer.parseInt(m.group(1)),
      Integer.parseInt(m.group(2)),
      Integer.parseInt(m.group(3)),
      Integer.parseInt(m.group(4))
    };
  }

  @Test
  public void keepsBpmnDiagramElementsOfOtherNamespaces() throws IOException {
    final String vendor =
        "<vendor:BPMNDiagram xmlns:vendor=\"http://example.com/vendor\" id=\"v\"/>";
    final String prefixed =
        "<bpmn:extensionElements>" + vendor + "</bpmn:extensionElements>";
    final String defaulted =
        "<bpmn:extensionElements><BPMNDiagram xmlns=\"http://example.com/vendor\" id=\"w\">"
            + "<x/></BPMNDiagram></bpmn:extensionElements>";
    final String xml =
        model("").replace("<bpmn:startEvent id=\"start\" />",
            "<bpmn:startEvent id=\"start\">" + prefixed + defaulted + "</bpmn:startEvent>");
    final String laid = Layout.addDi(xml);
    assertTrue(laid.contains(prefixed));
    assertTrue(laid.contains(defaulted));
    Scenarios.requireDi(laid, DIR);
    // A real DI diagram declared on definitions is still replaced.
    final String again = Layout.addDi(laid);
    assertEquals(1, again.split("<bpmndi:BPMNDiagram", -1).length - 1);
    assertTrue(again.contains(prefixed));
    assertTrue(again.contains(defaulted));
  }

  @Test
  public void keepsAVendorElementWhosePrefixIsBpmnDiagramUnderADefaultDiNamespace()
      throws IOException {
    // "BPMNDiagram" here is a vendor prefix, not a local name: the colon after it must not be
    // read as the end of an unqualified BPMNDiagram element in the (BPMN DI) default namespace.
    final String vendor =
        "<bpmn:extensionElements xmlns=\"" + DI_NS + "\""
            + " xmlns:BPMNDiagram=\"http://example.com/vendor\">"
            + "<BPMNDiagram:metadata/></bpmn:extensionElements>";
    final String xml =
        model("").replace("<bpmn:startEvent id=\"start\" />",
            "<bpmn:startEvent id=\"start\">" + vendor + "</bpmn:startEvent>");
    final String laid = Layout.addDi(xml);
    assertTrue(laid.contains(vendor));
    assertTrue(Layout.addDi(laid).contains(vendor));
  }

  private static final String DI_NS = "http://www.omg.org/spec/BPMN/20100524/DI";

  private static String withDiagram(final String diagram) {
    return model("").replace("</bpmn:definitions>", diagram + "</bpmn:definitions>");
  }

  @Test
  public void stripsADiagramWithANestedVendorBpmnDiagramRebindingThePrefix() throws IOException {
    final String old =
        "<bpmndi:BPMNDiagram xmlns:bpmndi=\"" + DI_NS + "\" id=\"old\">"
            + "<di:extension xmlns:di=\"http://www.omg.org/spec/DD/20100524/DI\">"
            + "<vendor:BPMNDiagram xmlns:vendor=\"http://example.com/vendor\"><x/></vendor:BPMNDiagram>"
            + "<bpmndi:BPMNDiagram xmlns:bpmndi=\"http://example.com/vendor\"><y/></bpmndi:BPMNDiagram>"
            + "</di:extension></bpmndi:BPMNDiagram>";
    final String laid = Layout.addDi(withDiagram(old));
    assertFalse(laid.contains("id=\"old\""));
    assertFalse(laid.contains("example.com/vendor"));
    assertEquals(1, count(laid, "<bpmndi:BPMNDiagram"));
    Scenarios.requireDi(laid, DIR);
  }

  @Test
  public void decodesReferencesInNamespaceDeclarations() throws IOException {
    final String old =
        "<bpmndi:BPMNDiagram xmlns:bpmndi=\"http://www.omg.org/spec/BPMN/20100524/D&#73;\""
            + " id=\"old\"/>";
    final String laid = Layout.addDi(withDiagram(old));
    assertFalse(laid.contains("id=\"old\""));
    assertEquals(1, count(laid, "<bpmndi:BPMNDiagram"));
  }

  @Test
  public void ignoresNamespaceLookalikesInsideAttributeValues() throws IOException {
    final String vendor =
        "<vendor:BPMNDiagram xmlns:vendor=\"http://example.com/vendor\""
            + " note=' xmlns:vendor=\"" + DI_NS + "\"' id=\"v\"/>";
    final String xml =
        model("").replace("<bpmn:startEvent id=\"start\" />",
            "<bpmn:startEvent id=\"start\"><bpmn:extensionElements>" + vendor
                + "</bpmn:extensionElements></bpmn:startEvent>");
    assertTrue(Layout.addDi(xml).contains(vendor));
  }
}
