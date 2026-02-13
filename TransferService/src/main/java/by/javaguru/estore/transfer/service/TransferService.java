package by.javaguru.estore.transfer.service;

import by.javaguru.estore.transfer.model.TransferRestModel;

public interface TransferService {
    public boolean transfer(TransferRestModel productPaymentRestModel);
}
