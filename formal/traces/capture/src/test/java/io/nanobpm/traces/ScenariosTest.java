/*
 * Part of the nano Zeebe differential-trace harness (formal/traces, #1391).
 */
package io.nanobpm.traces;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.nio.file.Path;
import org.junit.Test;

/**
 * Unit tests of the scenario DI contract in {@link Scenarios#requireDi}: the diagram must cover
 * every flow node with a shape and every sequence flow with an edge — partial DI is refused, as
 * the Rust loader refuses it.
 */
public class ScenariosTest {

  private static final Path DIR = Path.of("scenario-x");

  private static final String MODEL =
      """
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI">
        <bpmn:process id="p" isExecutable="true">
          <bpmn:startEvent id="start" />
          <bpmn:serviceTask id="task" />
          <bpmn:endEvent id="end" />
          <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="task" />
          <bpmn:sequenceFlow id="f2" sourceRef="task" targetRef="end" />
        </bpmn:process>
        <bpmndi:BPMNDiagram id="d1">
          <bpmndi:BPMNPlane id="plane1" bpmnElement="p">
            <bpmndi:BPMNShape id="start_di" bpmnElement="start" />
            <bpmndi:BPMNShape id="task_di" bpmnElement="task" />
            <bpmndi:BPMNShape id="end_di" bpmnElement="end" />
            <bpmndi:BPMNEdge id="f1_di" bpmnElement="f1" />
            <bpmndi:BPMNEdge id="f2_di" bpmnElement="f2" />
          </bpmndi:BPMNPlane>
        </bpmndi:BPMNDiagram>
      </bpmn:definitions>
      """;

  @Test
  public void completeDiIsAccepted() {
    Scenarios.requireDi(MODEL, DIR);
  }

  @Test
  public void missingDiagramIsRejected() {
    final String cut = MODEL.substring(0, MODEL.indexOf("<bpmndi:BPMNDiagram"));
    final Exception e =
        assertThrows(
            IllegalArgumentException.class, () -> Scenarios.requireDi(cut, DIR));
    assertTrue(e.getMessage(), e.getMessage().contains("plane=false"));
  }

  @Test
  public void oneMissingShapeIsRejected() {
    final String partial = MODEL.replace("bpmnElement=\"task\"", "bpmnElement=\"elsewhere\"");
    final Exception e =
        assertThrows(
            IllegalArgumentException.class, () -> Scenarios.requireDi(partial, DIR));
    assertTrue(e.getMessage(), e.getMessage().contains("task"));
  }

  @Test
  public void oneMissingEdgeIsRejected() {
    final String partial = MODEL.replace("bpmnElement=\"f2\"", "bpmnElement=\"elsewhere\"");
    final Exception e =
        assertThrows(
            IllegalArgumentException.class, () -> Scenarios.requireDi(partial, DIR));
    assertTrue(e.getMessage(), e.getMessage().contains("f2"));
  }

  @Test
  public void singleQuotedAndSpacedAttributesAreRecognised() {
    final String styled =
        MODEL.replace("bpmnElement=\"task\"", "bpmnElement = 'task'")
            .replace("id=\"f1\"", "id =\n          'f1'");
    Scenarios.requireDi(styled, DIR);
  }

  @Test
  public void aCommentedOutShapeIsNotCoverage() {
    final String commented =
        MODEL.replace(
            "<bpmndi:BPMNShape id=\"task_di\" bpmnElement=\"task\" />",
            "<!-- <bpmndi:BPMNShape id=\"task_di\" bpmnElement=\"task\" /> -->");
    final Exception e =
        assertThrows(
            IllegalArgumentException.class, () -> Scenarios.requireDi(commented, DIR));
    assertTrue(e.getMessage(), e.getMessage().contains("task"));
  }

  @Test
  public void aTagInsideCdataIsNotAFlowNode() {
    // Documentation quoting example XML inside CDATA is character data, not a real element:
    // the fictitious `example` task must not require a shape (the Rust tokenizer treats CDATA
    // as text too).
    final String documented =
        MODEL.replace(
            "<bpmn:startEvent id=\"start\" />",
            """
            <bpmn:startEvent id="start">
              <bpmn:documentation><![CDATA[Example: <bpmn:serviceTask id="example"/>]]></bpmn:documentation>
            </bpmn:startEvent>
            """);
    Scenarios.requireDi(documented, DIR);
  }

  @Test
  public void aHyphenatedOrDottedNamespacePrefixIsRecognised() {
    // Hyphens and dots are legal in XML namespace prefixes: renaming the DI prefix to
    // `bpmn-di` must not make `<bpmn-di:BPMNPlane>` invisible to the scan (the Rust
    // tokenizer's `local_name` splits on `:` regardless of the prefix's characters).
    final String renamed = MODEL.replace("bpmndi", "bpmn-di");
    Scenarios.requireDi(renamed, DIR);
  }

  @Test
  public void rejectsDuplicateIds() {
    // Two DI shapes sharing an id make every reference to it ambiguous.
    final String dup = MODEL.replace("id=\"end_di\"", "id=\"start_di\"");
    assertThrows(IllegalArgumentException.class, () -> Scenarios.requireDi(dup, DIR));
  }

  @Test
  public void rejectsDuplicateIdsAfterReferenceDecoding() {
    // `start&#95;di`, `start&#x5f;di` and `start_di` are one id to an XML parser.
    for (final String ref : new String[] {"&#95;", "&#x5f;", "&#x5F;"}) {
      final String dup = MODEL.replace("id=\"end_di\"", "id=\"start" + ref + "di\"");
      assertThrows(IllegalArgumentException.class, () -> Scenarios.requireDi(dup, DIR));
    }
  }

  @Test
  public void rejectsDuplicateIdsOnExtensionTagsWithAnyQualifiedName() {
    for (final String tag : new String[] {"x:meta-data", "x:meta.data", "meta-data"}) {
      final String dup =
          MODEL.replace("<bpmn:endEvent id=\"end\" />",
              "<bpmn:endEvent id=\"end\" /><" + tag + " id=\"start_di\"/>");
      assertThrows(tag, IllegalArgumentException.class, () -> Scenarios.requireDi(dup, DIR));
    }
  }

  @Test
  public void rejectsDuplicateIdsBetweenOverlappingOpaqueMarkers() {
    // A `<!--` inside a PI or CDATA section opens nothing: the elements after it are real.
    for (final String open : new String[] {"<?nano <!--?>", "<![CDATA[ <!-- ]]>"}) {
      final String dup =
          MODEL.replace("<bpmn:endEvent id=\"end\" />",
              "<bpmn:endEvent id=\"end\" />" + open + "<bpmn:task id=\"start_di\"/><!-- c -->");
      assertThrows(open, IllegalArgumentException.class, () -> Scenarios.requireDi(dup, DIR));
    }
  }

  @Test
  public void decodesPredefinedEntitiesAndKeepsUnknownOnes() {
    assertEquals("a<b>&\"'", Scenarios.decode("a&lt;b&gt;&amp;&quot;&apos;"));
    assertEquals("x&foo;", Scenarios.decode("x&foo;"));
  }
}
