package com.etf.mdp.common;

import java.rmi.Remote;
import java.rmi.RemoteException;

public interface InvoiceValidator extends Remote {
    ValidationResult validate(Invoice invoice) throws RemoteException;
}