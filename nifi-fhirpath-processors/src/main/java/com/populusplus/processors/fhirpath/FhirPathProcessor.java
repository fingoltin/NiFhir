/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.populusplus.processors.fhirpath;

import ca.uhn.fhir.context.FhirContext;
import ca.uhn.fhir.context.support.DefaultProfileValidationSupport;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.components.ValidationResult;
import org.apache.nifi.components.Validator;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.annotation.behavior.ReadsAttribute;
import org.apache.nifi.annotation.behavior.ReadsAttributes;
import org.apache.nifi.annotation.behavior.WritesAttribute;
import org.apache.nifi.annotation.behavior.WritesAttributes;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.ProcessorInitializationContext;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.util.StandardValidators;
import org.hl7.fhir.instance.model.api.IBase;
import org.hl7.fhir.instance.model.api.IBaseResource;

import java.io.InputStream;
import java.util.List;
import java.util.Set;

@Tags({"fhir", "hl7"})
@CapabilityDescription("Maps dynamic properties to FHIRPath attributes based on Flowfile content.")
@ReadsAttributes({@ReadsAttribute(attribute="", description="")})
@WritesAttributes({@WritesAttribute(attribute="", description="")})
public class FhirPathProcessor extends AbstractProcessor {

    public static final Validator FHIRPATH_VALIDATOR = (subject, input, context) -> {
        final ValidationResult.Builder builder = new ValidationResult.Builder();
        builder.subject("FHIRPath").input(subject);
        var fhir = FhirContext.forR4Cached();
        fhir.setValidationSupport(new DefaultProfileValidationSupport(fhir));
        try {
            fhir.newFhirPath().parse(input);
            builder.valid(true);
        } catch (Exception e) {
            builder.valid(false).explanation(e.getMessage());
        }
        return builder.build();
    };

    public static final Relationship REL_SUCCESS = new Relationship.Builder()
            .name("success")
            .description("At least one property matched")
            .build();

    public static final Relationship REL_UNMATCHED = new Relationship.Builder()
            .name("unmatched")
            .description("Flowfile content was not a FHIR R4 resource or none matched")
            .build();

    private List<PropertyDescriptor> descriptors;

    private Set<Relationship> relationships;

    @Override
    protected void init(final ProcessorInitializationContext context) {
        relationships = Set.of(REL_SUCCESS, REL_UNMATCHED);
    }

    @Override
    public Set<Relationship> getRelationships() {
        return this.relationships;
    }

    @Override
    public final List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return descriptors;
    }

    @Override
    protected PropertyDescriptor getSupportedDynamicPropertyDescriptor(String propertyDescriptorName) {
        return new PropertyDescriptor.Builder()
                .dynamic(true)
                .addValidator(StandardValidators.ATTRIBUTE_KEY_PROPERTY_NAME_VALIDATOR)
                .addValidator(FHIRPATH_VALIDATOR)
                .name(propertyDescriptorName)
                .build();
    }

    @Override
    public void onTrigger(final ProcessContext context, final ProcessSession session) {
        FlowFile flowFile = session.get();
        if (flowFile == null) {
            return;
        }
        // TODO implement
        var fhir = FhirContext.forR4Cached();
        IBaseResource resource;
        try (InputStream file = session.read(flowFile)) {
            resource = fhir.newJsonParser().parseResource(file);
        } catch (Exception e) {
            getLogger().warn("Flowfile was not a FHIR resource!");
            session.transfer(flowFile, REL_UNMATCHED);
            return;
        }

        var path = fhir.newFhirPath();
        var matched = false;
        for (var property : context.getProperties().entrySet()) {
            var evaluated = path.evaluate(resource, property.getValue(), IBase.class);
            if (!evaluated.isEmpty()) {
                matched = true;
                flowFile = session.putAttribute(flowFile, property.getKey().getName(), evaluated.getFirst().toString());
            }
        }

        session.transfer(flowFile, matched ? REL_SUCCESS : REL_UNMATCHED);
    }
}
