package org.folio.service.processing.reader.model;

import static io.xlate.edi.stream.EDIStreamConstants.Delimiters.DATA_ELEMENT;
import static io.xlate.edi.stream.EDIStreamConstants.Delimiters.RELEASE;

import java.util.Map;
import org.folio.service.processing.reader.EdifactParser;

/**
 * EdifactFooterState is a class for return EDIFACT invoice and for receiving ControlReference from UNB tag.
 * ControlReference value will be use for building footer segment when processing with chunks.
 */
public class EdifactGeneralState extends EdifactState {

  /**
   * Position of the interchange control reference (data element 0020) in the UNB segment, the segment tag being 0.
   * Optional elements can follow it, so it is not necessarily the last one.
   */
  private static final int CONTROL_REFERENCE_POSITION = 5;

  private final StringBuilder content = new StringBuilder();
  private String controlReference = "";

  public EdifactGeneralState(EdifactParser edifactParser, Map<String, Character> delimiters) {
    super(edifactParser, delimiters);
  }

  @Override
  public void handle(String data) {
    if (data.contains(INTERCHANGE_TAG + getDataElementSeparator())) {
      controlReference = getDataElement(data, CONTROL_REFERENCE_POSITION);
    }
    content.append(data).append(getSegmentSeparator());
  }

  @Override
  public String getContent() {
    return content.toString();
  }

  @Override
  public void cleanContent() {
    content.setLength(0);
  }

  public String getControlReference() {
    return controlReference;
  }

  /**
   * Returns the raw data element at the given position, ignoring separators escaped by the release character.
   */
  private String getDataElement(String segment, int position) {
    char separator = delimiters.get(DATA_ELEMENT);
    Character release = delimiters.get(RELEASE);
    int currentPosition = 0;
    int elementStart = 0;
    for (int i = 0; i < segment.length(); i++) {
      char current = segment.charAt(i);
      if (release != null && current == release) {
        i++;
      } else if (current == separator) {
        if (currentPosition == position) {
          return segment.substring(elementStart, i);
        }
        currentPosition++;
        elementStart = i + 1;
      }
    }
    return currentPosition == position ? segment.substring(elementStart) : "";
  }
}
