package by.javaguru.estore.transfer.model;

import java.math.BigDecimal;

public class TransferRestModel {
    private String senderId;    // кто оправляет
    private String recepientId; // кому отправляют
    private BigDecimal amount;

    public BigDecimal getAmount() {
        return amount;
    }
    public void setAmount(BigDecimal amount) {
        this.amount = amount;
    }
    public String getSenderId() {
        return senderId;
    }
    public void setSenderId(String senderId) {
        this.senderId = senderId;
    }
    public String getRecepientId() {
        return recepientId;
    }
    public void setRecepientId(String recepientId) {
        this.recepientId = recepientId;
    }

}
