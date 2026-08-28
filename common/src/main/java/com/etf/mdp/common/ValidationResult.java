package com.etf.mdp.common;

import java.io.Serializable;
import java.util.List;

public class ValidationResult implements Serializable {
    private static final long serialVersionUID = 1L;

    private boolean valid;
    private List<String> errors;
    private String validatorTimestamp;

    public ValidationResult() {}

    public ValidationResult(boolean valid, List<String> errors, String validatorTimestamp) {
        this.valid = valid;
        this.errors = errors;
        this.validatorTimestamp = validatorTimestamp;
    }

    public boolean isValid() { return valid; }
    public void setValid(boolean valid) { this.valid = valid; }

    public List<String> getErrors() { return errors; }
    public void setErrors(List<String> errors) { this.errors = errors; }

    public String getValidatorTimestamp() { return validatorTimestamp; }
    public void setValidatorTimestamp(String validatorTimestamp) { this.validatorTimestamp = validatorTimestamp; }
}