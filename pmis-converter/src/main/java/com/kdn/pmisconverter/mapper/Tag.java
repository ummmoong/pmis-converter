package com.kdn.pmisconverter.mapper;

public class Tag {
    private String plantCode;
    private String orgTag;
    private String stdTag;
    private int dataType;

    public String getPlantCode() { return plantCode; }
    public String getOrgTag() { return orgTag; }
    public String getStdTag() { return stdTag == null ? orgTag : stdTag; }
    public int getDataType() { return dataType; }
}
