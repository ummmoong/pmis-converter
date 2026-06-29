package com.kdn.pmisconverter.mapper;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

@Mapper
public interface TagMapper {
    List<Tag> getAllTags(@Param("plantCodes") List<String> plantCodes);
}
